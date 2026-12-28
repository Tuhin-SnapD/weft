"""Models: SQL files in models/, run in dependency order.

A model is a file whose name is its table name and whose header may declare
`-- depends: a, b`. Order comes from those declarations, not from file order, so
renaming a file never silently changes what runs first.
"""

from __future__ import annotations

import pathlib
import re
from dataclasses import dataclass

import duckdb

from .warehouse import table_exists

HEADER_RE = re.compile(r"^--\s*(?P<key>depends|name|description):\s*(?P<value>.+?)\s*$")


class ModelError(Exception):
    """A model graph that cannot be ordered, or a model that will not run."""


@dataclass(frozen=True)
class Model:
    name: str
    path: pathlib.Path
    depends: tuple[str, ...]
    sql: str


def _parse(path: pathlib.Path) -> Model:
    name = path.stem
    depends: tuple[str, ...] = ()
    body: list[str] = []
    for line in path.read_text().splitlines():
        match = HEADER_RE.match(line)
        if match and not body:
            if match.group("key") == "depends":
                depends = tuple(d.strip() for d in match.group("value").split(",") if d.strip())
            elif match.group("key") == "name":
                name = match.group("value")
            continue
        body.append(line)
    sql = "\n".join(body).strip().rstrip(";")
    if not sql:
        raise ModelError(f"{path}: no SQL")
    return Model(name=name, path=path, depends=depends, sql=sql)


def discover(models_dir: str | pathlib.Path) -> dict[str, Model]:
    models: dict[str, Model] = {}
    for path in sorted(pathlib.Path(models_dir).glob("*.sql")):
        model = _parse(path)
        if model.name in models:
            raise ModelError(f"two models are named {model.name}")
        models[model.name] = model
    return models


def _validate_selection(models: dict[str, Model], select: set[str] | None) -> None:
    missing = (select or set()) - models.keys()
    if missing:
        raise ModelError(f"no such model: {', '.join(sorted(missing))}")


def order(
    models: dict[str, Model],
    select: set[str] | None = None,
    *,
    available: set[str] | None = None,
) -> list[str]:
    """Topologically sort the graph and select models plus their dependents.

    If materialized tables are supplied, also include missing prerequisites
    (and their dependents). Without warehouse information, only the selected
    models and their downstream closure are requested.
    """
    _validate_selection(models, select)
    ordered: list[str] = []
    state: dict[str, str] = {}

    def visit(name: str) -> None:
        mark = state.get(name)
        if mark == "done":
            return
        if mark == "visiting":
            raise ModelError(f"dependency cycle through {name}")
        state[name] = "visiting"
        for dep in models[name].depends:
            if dep not in models:
                raise ModelError(f"{name} depends on {dep}, which does not exist")
            visit(dep)
        state[name] = "done"
        ordered.append(name)

    # Validate the entire graph before any selected build can change the warehouse.
    for name in sorted(models):
        visit(name)
    if not select:
        return ordered

    dependents: dict[str, list[str]] = {name: [] for name in models}
    for name, model in models.items():
        for dep in model.depends:
            dependents[dep].append(name)

    existing = models.keys() if available is None else available
    wanted: set[str] = set()
    stack = list(select)
    while stack:
        name = stack.pop()
        if name in wanted:
            continue
        wanted.add(name)
        stack.extend(dependents[name])
        stack.extend(dep for dep in models[name].depends if dep not in existing)

    return [name for name in ordered if name in wanted]


def build(
    con: duckdb.DuckDBPyConnection,
    models_dir: str | pathlib.Path,
    select: set[str] | None = None,
    *,
    refresh_all: bool = False,
) -> list[str]:
    """Replace a consistent set of model tables atomically, in dependency order.

    Reuse existing upstream tables on a selected build. A pipeline that
    reloaded raw sources can request a full refresh instead, since raw-to-model
    dependencies are not declared in the graph.
    """
    models = discover(models_dir)
    _validate_selection(models, select)
    if refresh_all:
        select = None
    available = {name for name in models if table_exists(con, "main", name)} if select else None
    ordered = order(models, select, available=available)
    if not ordered:
        return []
    con.begin()
    try:
        for name in ordered:
            model = models[name]
            try:
                con.execute(f"CREATE OR REPLACE TABLE main.{name} AS {model.sql}")
            except Exception as exc:  # noqa: BLE001 - re-raised with the model's name
                raise ModelError(f"{model.path.name}: {exc}") from exc
    except BaseException:
        con.rollback()
        raise
    con.commit()
    return ordered
