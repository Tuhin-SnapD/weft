"""The command line: ingest, build, check, and the whole run with retries."""

from __future__ import annotations

import argparse
import pathlib
import sys

from . import checks as checks_mod
from . import ingest as ingest_mod
from . import models as models_mod
from .orchestrator import Task, TaskFailed, run_tasks
from .warehouse import META_SCHEMA, connect, row_count

ROOT = pathlib.Path(__file__).resolve().parent.parent


def _connect(args: argparse.Namespace):
    return connect(args.warehouse)


def cmd_ingest(args: argparse.Namespace) -> int:
    con = _connect(args)
    for result in ingest_mod.load_all(con, force=args.force):
        state = "skipped (already loaded)" if result.skipped else "loaded"
        print(f"{result.source:<8} {state:<24} rows={result.loaded} rejected={result.rejected}")
    return 0


def cmd_build(args: argparse.Namespace) -> int:
    con = _connect(args)
    select = set(args.select) if args.select else None
    for name in models_mod.build(con, args.models, select):
        print(f"built {name} rows={row_count(con, 'main', name)}")
    return 0


def _trip_sample(result: checks_mod.CheckResult) -> str:
    if not result.sample_trip_ids:
        return ""
    return " trip_id: " + ", ".join(map(str, result.sample_trip_ids))


def cmd_check(args: argparse.Namespace) -> int:
    con = _connect(args)
    results = checks_mod.run(con, args.checks)
    failed = 0
    for result in results:
        if result.error is not None:
            status = f"FAILED: {result.error}"
        else:
            status = "ok" if result.ok else f"FAILED ({result.failures} rows){_trip_sample(result)}"
        print(f"{result.name:<28} {status}")
        if not result.ok:
            failed += 1
    return 1 if failed else 0


def cmd_run(args: argparse.Namespace) -> int:
    """The whole pipeline as one retrying run, with every attempt logged."""
    con = _connect(args)
    select = set(args.select) if args.select else None
    before_load = ingest_mod.load_revision(con) if select else None

    def raw_reloaded() -> bool:
        return bool(select) and (args.force or ingest_mod.load_revision(con) != before_load)

    def _run_build():
        return models_mod.build(con, args.models, select, refresh_all=raw_reloaded())

    def _run_checks():
        check_results = checks_mod.run(con, args.checks)
        failed = [c for c in check_results if not c.ok]
        if failed:
            details = "; ".join(
                f"check {c.name} could not run: {c.error}"
                if c.error is not None
                else f"{c.name} ({c.failures} rows){_trip_sample(c)} {c.description}"
                for c in failed
            )
            raise RuntimeError(details)
        return check_results

    tasks = [
        Task("ingest", lambda: ingest_mod.load_all(con, force=args.force), retries=args.retries),
        Task("build", _run_build, retries=args.retries, depends=("ingest",)),
        Task("check", _run_checks, retries=0, depends=("build",)),
    ]
    try:
        results = run_tasks(con, tasks)
    except TaskFailed as exc:
        print(f"run failed: {exc}", file=sys.stderr)
        return 1

    if raw_reloaded():
        print("Raw inputs reloaded; rebuilt all models to keep the warehouse consistent.")
    for result in results:
        print(f"{result.name:<8} {result.seconds:>6.2f}s  attempts={result.attempts}")
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    con = _connect(args)
    print("loads:")
    for row in con.execute(
        f"SELECT source, rows_loaded, rows_rejected, loaded_at FROM {META_SCHEMA}.loads ORDER BY source"
    ).fetchall():
        print(f"  {row[0]:<8} rows={row[1]} rejected={row[2]} at={row[3]}")
    print("recent runs:")
    for row in con.execute(
        f"SELECT task, status, attempts, ended_at FROM {META_SCHEMA}.runs ORDER BY ended_at DESC LIMIT 10"
    ).fetchall():
        print(f"  {row[0]:<8} {row[1]:<7} attempts={row[2]} at={row[3]}")
    return 0


def cmd_ui(args: argparse.Namespace) -> int:
    from . import ui as ui_mod

    ui_mod.serve(
        warehouse=args.warehouse,
        models_dir=args.models,
        checks_dir=args.checks,
        host=args.host,
        port=args.port,
        open_browser=not args.no_browser,
    )
    return 0


def _common(*, suppress_defaults: bool = False) -> argparse.ArgumentParser:
    """The options every subcommand takes, so they work before or after it."""
    common = argparse.ArgumentParser(add_help=False)
    warehouse_default = argparse.SUPPRESS if suppress_defaults else "weft.duckdb"
    models_default = argparse.SUPPRESS if suppress_defaults else str(ROOT / "models")
    checks_default = argparse.SUPPRESS if suppress_defaults else str(ROOT / "checks")
    common.add_argument(
        "--warehouse", default=warehouse_default, help="path to the DuckDB file (default: weft.duckdb)"
    )
    common.add_argument(
        "--models", default=models_default, help="directory of model SQL (default: models/)"
    )
    common.add_argument(
        "--checks", default=checks_default, help="directory of check SQL (default: checks/)"
    )
    return common


def build_parser() -> argparse.ArgumentParser:
    sub_common = _common(suppress_defaults=True)
    parser = argparse.ArgumentParser(
        prog="weft", description="a small ELT pipeline over trip data", parents=[_common()]
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("ingest", parents=[sub_common], help="load the CSVs into the raw schema")
    p.add_argument("--force", action="store_true", help="reload even if the file is unchanged")
    p.set_defaults(func=cmd_ingest)

    p = sub.add_parser("build", parents=[sub_common], help="run the SQL models in dependency order")
    p.add_argument("--select", nargs="*", help="rebuild these models, their dependents, and any missing prerequisites")
    p.set_defaults(func=cmd_build)

    p = sub.add_parser("check", parents=[sub_common], help="run the data checks")
    p.set_defaults(func=cmd_check)

    p = sub.add_parser("run", parents=[sub_common], help="ingest, build and check as one retrying run")
    p.add_argument("--force", action="store_true")
    p.add_argument("--select", nargs="*", help="rebuild selected models, dependents and missing prerequisites (all models if raw inputs reload)")
    p.add_argument("--retries", type=int, default=2, help="retries per task on failure")
    p.set_defaults(func=cmd_run)

    p = sub.add_parser("status", parents=[sub_common], help="what has been loaded and how recent runs went")
    p.set_defaults(func=cmd_status)

    p = sub.add_parser("ui", parents=[sub_common], help="start the local web UI workbench")
    p.add_argument("--host", default="127.0.0.1", help="host to bind (default: 127.0.0.1)")
    p.add_argument("--port", type=int, default=8765, help="port to listen on (default: 8765)")
    p.add_argument("--no-browser", action="store_true", help="do not open a browser automatically")
    p.set_defaults(func=cmd_ui)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
