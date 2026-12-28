"""Local web UI server for weft: zero extra dependencies, full pipeline control.

Serves a static HTML/CSS/JS workbench and exposes a JSON API directly over the
existing weft modules (ingest, models, checks, orchestrator, warehouse).
"""

from __future__ import annotations

import datetime as dt
import decimal
import json
import mimetypes
import pathlib
import re
import threading
import time
import urllib.parse
import webbrowser
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import duckdb

from . import checks as checks_mod
from . import ingest as ingest_mod
from . import models as models_mod
from .orchestrator import Task, TaskFailed, run_tasks
from .warehouse import META_SCHEMA, RAW_SCHEMA, connect, row_count, table_exists

STATIC_DIR = pathlib.Path(__file__).resolve().parent / "ui_static"
ALLOWED_SCHEMAS = {"main", RAW_SCHEMA, META_SCHEMA}
READ_ONLY_PREFIX_RE = re.compile(
    r"^\s*(SELECT|WITH|DESCRIBE|DESC|SHOW|SUMMARIZE|EXPLAIN|PRAGMA|VALUES|TABLE)\b",
    re.IGNORECASE,
)


def _json_safe(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, decimal.Decimal):
        return float(value)
    if isinstance(value, (dt.datetime, dt.date, dt.time)):
        return value.isoformat(sep=" ") if isinstance(value, dt.datetime) else value.isoformat()
    if isinstance(value, pathlib.Path):
        return str(value)
    if isinstance(value, bytes):
        return value.hex()
    return str(value)


def _rows_as_dicts(cursor: duckdb.DuckDBPyConnection) -> tuple[list[str], list[dict[str, Any]]]:
    cols = [d[0] for d in (cursor.description or [])]
    rows = [
        {col: _json_safe(val) for col, val in zip(cols, row)}
        for row in cursor.fetchall()
    ]
    return cols, rows


def _rows_as_lists(
    cursor: duckdb.DuckDBPyConnection, *, limit: int | None = None
) -> tuple[list[str], list[list[Any]]]:
    cols = [d[0] for d in (cursor.description or [])]
    data = cursor.fetchall() if limit is None else cursor.fetchmany(limit)
    rows = [[_json_safe(val) for val in row] for row in data]
    return cols, rows


def _strip_sql_comments(sql: str) -> str:
    """Remove SQL comments without changing quoted string or identifier text."""
    result: list[str] = []
    i = 0
    state = "normal"
    dollar_quote = ""
    block_depth = 0

    while i < len(sql):
        if state == "normal":
            if sql.startswith("--", i):
                state = "line_comment"
                i += 2
            elif sql.startswith("/*", i):
                state = "block_comment"
                block_depth = 1
                i += 2
            elif sql[i] == "'":
                state = "single_quote"
                result.append(sql[i])
                i += 1
            elif sql[i] == '"':
                state = "double_quote"
                result.append(sql[i])
                i += 1
            elif sql[i] == "$":
                match = re.match(r"\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$", sql[i:])
                if match:
                    dollar_quote = match.group(0)
                    state = "dollar_quote"
                    result.append(dollar_quote)
                    i += len(dollar_quote)
                else:
                    result.append(sql[i])
                    i += 1
            else:
                result.append(sql[i])
                i += 1
        elif state == "single_quote":
            result.append(sql[i])
            if sql.startswith("''", i):
                result.append(sql[i + 1])
                i += 2
            elif sql[i] == "'":
                state = "normal"
                i += 1
            else:
                i += 1
        elif state == "double_quote":
            result.append(sql[i])
            if sql.startswith('""', i):
                result.append(sql[i + 1])
                i += 2
            elif sql[i] == '"':
                state = "normal"
                i += 1
            else:
                i += 1
        elif state == "dollar_quote":
            if sql.startswith(dollar_quote, i):
                result.append(dollar_quote)
                i += len(dollar_quote)
                state = "normal"
            else:
                result.append(sql[i])
                i += 1
        elif state == "line_comment":
            if sql[i] == ";":
                # Keep the statement separator so the single-statement guard
                # still rejects a second statement hidden in a comment.
                line_end = i
                while line_end < len(sql) and sql[line_end] not in "\r\n":
                    line_end += 1
                result.append(sql[i:line_end])
                i = line_end
                continue
            if sql[i] in "\r\n":
                result.append(sql[i])
                state = "normal"
            i += 1
        else:  # block_comment
            if sql.startswith("/*", i):
                block_depth += 1
                i += 2
            elif sql.startswith("*/", i):
                block_depth -= 1
                i += 2
                if block_depth == 0:
                    state = "normal"
            else:
                if sql[i] in "\r\n":
                    result.append(sql[i])
                elif sql[i] == ";":
                    result.append(";")
                i += 1

    return "".join(result).strip()


def _parse_model_descriptions(models_dir: pathlib.Path) -> dict[str, str]:
    descriptions: dict[str, str] = {}
    for path in sorted(models_dir.glob("*.sql")):
        name = path.stem
        desc = ""
        for line in path.read_text(encoding="utf-8").splitlines():
            match = models_mod.HEADER_RE.match(line)
            if not match:
                break
            if match.group("key") == "name":
                name = match.group("value")
            elif match.group("key") == "description":
                desc = match.group("value")
        descriptions[name] = desc
    return descriptions


def _compute_dag_layers(models: dict[str, models_mod.Model]) -> dict[str, int]:
    layers: dict[str, int] = {}

    def depth(name: str, seen: set[str]) -> int:
        if name in layers:
            return layers[name]
        if name in seen:
            return 0
        deps = [d for d in models[name].depends if d in models]
        if not deps:
            layers[name] = 0
        else:
            layers[name] = 1 + max(depth(d, seen | {name}) for d in deps)
        return layers[name]

    for name in models:
        depth(name, set())
    return layers


class WeftAppState:
    """Thread-safe wrapper around a DuckDB warehouse connection and weft directories."""

    def __init__(
        self,
        warehouse: str | pathlib.Path,
        models_dir: str | pathlib.Path,
        checks_dir: str | pathlib.Path,
    ) -> None:
        self.warehouse = str(warehouse)
        self.models_dir = pathlib.Path(models_dir)
        self.checks_dir = pathlib.Path(checks_dir)
        self.lock = threading.Lock()
        self.con = connect(self.warehouse)

    def close(self) -> None:
        with self.lock:
            self.con.close()

    def _run_checks_detailed(self, con: duckdb.DuckDBPyConnection, limit: int = 50) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        for check in checks_mod.discover(self.checks_dir):
            try:
                cur = con.execute(check.sql)
                cols, rows = _rows_as_lists(cur)
            except Exception as exc:  # noqa: BLE001
                results.append(
                    {
                        "name": check.name,
                        "description": check.description,
                        "sql": check.sql,
                        "ok": False,
                        "error": str(exc),
                        "failures": 0,
                        "columns": [],
                        "sample_rows": [],
                    }
                )
                continue
            results.append(
                {
                    "name": check.name,
                    "description": check.description,
                    "sql": check.sql,
                    "ok": len(rows) == 0,
                    "error": None,
                    "failures": len(rows),
                    "columns": cols,
                    "sample_rows": rows[:limit],
                }
            )
        return results

    def _sources_snapshot(self, con: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
        manifest_rows = con.execute(
            f"SELECT source, table_name, sha256, rows_loaded, rows_rejected, loaded_at "
            f"FROM {META_SCHEMA}.loads"
        ).fetchall()
        manifest = {r[0]: r for r in manifest_rows}
        out: list[dict[str, Any]] = []
        for source in ingest_mod.SOURCES.values():
            exists = source.path.exists()
            size_bytes = source.path.stat().st_size if exists else 0
            current_sha = ingest_mod.sha256_of(source.path) if exists else None
            loaded = manifest.get(source.table)
            loaded_sha = loaded[2] if loaded else None
            up_to_date = bool(current_sha and loaded_sha and current_sha == loaded_sha)
            out.append(
                {
                    "table": source.table,
                    "path": str(source.path),
                    "exists": exists,
                    "size_bytes": size_bytes,
                    "current_sha256": current_sha,
                    "loaded_sha256": loaded_sha,
                    "is_up_to_date": up_to_date,
                    "rows_loaded": int(loaded[3]) if loaded else 0,
                    "rows_rejected": int(loaded[4]) if loaded else 0,
                    "loaded_at": _json_safe(loaded[5]) if loaded else None,
                    "raw_count": row_count(con, RAW_SCHEMA, source.table),
                    "rejected_count": row_count(con, RAW_SCHEMA, f"{source.table}__rejected"),
                    "columns": [
                        {
                            "name": col,
                            "type": typ,
                            "required": col in source.required,
                        }
                        for col, typ in source.types.items()
                    ],
                }
            )
        return out

    def _models_snapshot(self, con: duckdb.DuckDBPyConnection) -> dict[str, Any]:
        discovered = models_mod.discover(self.models_dir)
        descriptions = _parse_model_descriptions(self.models_dir)
        error: str | None = None
        try:
            topo = models_mod.order(discovered)
        except models_mod.ModelError as exc:
            topo = sorted(discovered)
            error = str(exc)
        layers = _compute_dag_layers(discovered)
        dependents: dict[str, list[str]] = {name: [] for name in discovered}
        for name, model in discovered.items():
            for dep in model.depends:
                if dep in dependents:
                    dependents[dep].append(name)
        items = []
        for name in topo:
            model = discovered[name]
            exists = table_exists(con, "main", name)
            items.append(
                {
                    "name": name,
                    "file": model.path.name,
                    "description": descriptions.get(name, ""),
                    "depends": list(model.depends),
                    "dependents": sorted(dependents.get(name, [])),
                    "sql": model.sql,
                    "exists": exists,
                    "row_count": row_count(con, "main", name) if exists else 0,
                    "layer": layers.get(name, 0),
                }
            )
        return {"models": items, "order": topo, "error": error}

    def get_overview(self) -> dict[str, Any]:
        with self.lock:
            con = self.con
            tables_raw = con.execute(
                """
                SELECT table_schema, table_name
                FROM information_schema.tables
                WHERE table_schema IN ('main', 'raw', 'meta')
                ORDER BY table_schema, table_name
                """
            ).fetchall()
            tables = [
                {"schema": schema, "name": name, "rows": row_count(con, schema, name)}
                for schema, name in tables_raw
            ]

            staged = row_count(con, "main", "stg_trips")
            clean = row_count(con, "main", "fct_trips")
            quarantined = row_count(con, "main", "trips_quarantine")
            zones = row_count(con, "main", "dim_zones")
            raw_trips_rej = row_count(con, RAW_SCHEMA, "trips__rejected")
            raw_zones_rej = row_count(con, RAW_SCHEMA, "zones__rejected")

            kpis: dict[str, Any] = {
                "staged_trips": staged,
                "clean_trips": clean,
                "quarantined_trips": quarantined,
                "rejected_rows": raw_trips_rej + raw_zones_rej,
                "zones": zones,
                "total_revenue": 0.0,
                "avg_total": 0.0,
                "avg_distance": 0.0,
                "avg_minutes": 0.0,
                "total_tips": 0.0,
            }
            boroughs: list[dict[str, Any]] = []
            quarantine_reasons: list[dict[str, Any]] = []
            if table_exists(con, "main", "fct_trips") and clean > 0:
                stats = con.execute(
                    """
                    SELECT
                        round(sum(total_amount), 2),
                        round(avg(total_amount), 2),
                        round(avg(trip_distance), 2),
                        round(avg(duration_minutes), 1),
                        round(sum(tip_amount), 2)
                    FROM main.fct_trips
                    """
                ).fetchone()
                kpis.update(
                    {
                        "total_revenue": float(stats[0] or 0),
                        "avg_total": float(stats[1] or 0),
                        "avg_distance": float(stats[2] or 0),
                        "avg_minutes": float(stats[3] or 0),
                        "total_tips": float(stats[4] or 0),
                    }
                )
                for row in con.execute(
                    """
                    SELECT
                        coalesce(pickup_borough, 'NULL') AS borough,
                        count(*) AS trips,
                        round(sum(total_amount), 2) AS revenue,
                        round(avg(total_amount), 2) AS avg_total
                    FROM main.fct_trips
                    GROUP BY 1
                    ORDER BY 2 DESC
                    """
                ).fetchall():
                    boroughs.append(
                        {
                            "borough": row[0],
                            "trips": int(row[1]),
                            "revenue": float(row[2] or 0),
                            "avg_total": float(row[3] or 0),
                        }
                    )

            if table_exists(con, "main", "trips_quarantine"):
                for row in con.execute(
                    "SELECT reason, count(*) FROM main.trips_quarantine GROUP BY 1 ORDER BY 2 DESC"
                ).fetchall():
                    quarantine_reasons.append({"reason": row[0], "count": int(row[1])})

            checks_list = self._run_checks_detailed(con, limit=10) if table_exists(con, "main", "fct_trips") else []
            checks_ok = sum(1 for c in checks_list if c["ok"])

            sources = self._sources_snapshot(con)
            models_info = self._models_snapshot(con)

            recent_runs_cur = con.execute(
                f"SELECT run_id, task, status, attempts, started_at, ended_at, detail "
                f"FROM {META_SCHEMA}.runs ORDER BY ended_at DESC LIMIT 12"
            )
            _, recent_runs = _rows_as_dicts(recent_runs_cur)

            return {
                "warehouse": self.warehouse,
                "warehouse_exists": pathlib.Path(self.warehouse).exists() if self.warehouse != ":memory:" else True,
                "warehouse_size_bytes": (
                    pathlib.Path(self.warehouse).stat().st_size
                    if self.warehouse != ":memory:" and pathlib.Path(self.warehouse).exists()
                    else 0
                ),
                "models_dir": str(self.models_dir),
                "checks_dir": str(self.checks_dir),
                "kpis": kpis,
                "reconciliation": {
                    "staged": staged,
                    "clean": clean,
                    "quarantined": quarantined,
                    "reconciled": staged == clean + quarantined,
                    "has_data": staged > 0,
                },
                "checks_summary": {
                    "ok": checks_ok,
                    "total": len(checks_list),
                    "failed": len(checks_list) - checks_ok,
                },
                "checks": checks_list,
                "boroughs": boroughs,
                "quarantine_reasons": quarantine_reasons,
                "sources": sources,
                "models": models_info["models"],
                "model_order": models_info["order"],
                "tables": tables,
                "recent_runs": recent_runs,
            }

    def get_sources(self) -> dict[str, Any]:
        with self.lock:
            return {"sources": self._sources_snapshot(self.con)}

    def get_models(self) -> dict[str, Any]:
        with self.lock:
            return self._models_snapshot(self.con)

    def get_checks(self) -> dict[str, Any]:
        with self.lock:
            return {"checks": self._run_checks_detailed(self.con, limit=100)}

    def get_quarantine(self) -> dict[str, Any]:
        with self.lock:
            con = self.con
            sql_path = self.models_dir / "trips_quarantine.sql"
            sql = sql_path.read_text(encoding="utf-8") if sql_path.exists() else ""
            staged = row_count(con, "main", "stg_trips")
            clean = row_count(con, "main", "fct_trips")
            quarantined = row_count(con, "main", "trips_quarantine")
            if not table_exists(con, "main", "trips_quarantine"):
                return {
                    "exists": False,
                    "sql": sql,
                    "reasons": [],
                    "columns": [],
                    "rows": [],
                    "reconciliation": {
                        "staged": staged,
                        "clean": clean,
                        "quarantined": quarantined,
                        "reconciled": staged == clean + quarantined,
                    },
                }
            reasons = [
                {"reason": r[0], "count": int(r[1])}
                for r in con.execute(
                    "SELECT reason, count(*) FROM main.trips_quarantine GROUP BY 1 ORDER BY 2 DESC"
                ).fetchall()
            ]
            cur = con.execute(
                """
                SELECT
                    q.trip_id,
                    q.reason,
                    q.pickup_at,
                    q.dropoff_at,
                    round(q.duration_minutes, 1) AS duration_minutes,
                    round(q.total_amount, 2) AS total_amount,
                    q.pickup_location_id,
                    pu.zone AS pickup_zone,
                    q.dropoff_location_id,
                    dz.zone AS dropoff_zone
                FROM main.trips_quarantine AS q
                LEFT JOIN main.dim_zones AS pu ON pu.location_id = q.pickup_location_id
                LEFT JOIN main.dim_zones AS dz ON dz.location_id = q.dropoff_location_id
                ORDER BY q.reason, q.trip_id
                LIMIT 500
                """
            )
            cols, rows = _rows_as_dicts(cur)
            return {
                "exists": True,
                "sql": sql,
                "reasons": reasons,
                "columns": cols,
                "rows": rows,
                "reconciliation": {
                    "staged": staged,
                    "clean": clean,
                    "quarantined": quarantined,
                    "reconciled": staged == clean + quarantined,
                },
            }

    def get_analytics(self, params: dict[str, list[str]]) -> dict[str, Any]:
        with self.lock:
            con = self.con
            if not table_exists(con, "main", "fct_trips"):
                return {"exists": False}

            _, agg_rows = _rows_as_dicts(
                con.execute("SELECT * FROM main.agg_borough_hourly ORDER BY pickup_borough, pickup_hour")
            ) if table_exists(con, "main", "agg_borough_hourly") else ([], [])

            _, borough_rows = _rows_as_dicts(
                con.execute(
                    """
                    SELECT
                        coalesce(pickup_borough, 'NULL') AS borough,
                        count(*) AS trips,
                        round(sum(total_amount), 2) AS revenue,
                        round(avg(total_amount), 2) AS avg_total,
                        round(avg(trip_distance), 2) AS avg_distance,
                        round(avg(duration_minutes), 1) AS avg_minutes,
                        round(sum(tip_amount), 2) AS tips
                    FROM main.fct_trips
                    GROUP BY 1
                    ORDER BY trips DESC
                    """
                )
            )

            _, hourly_rows = _rows_as_dicts(
                con.execute(
                    """
                    SELECT
                        pickup_hour AS hour,
                        count(*) AS trips,
                        round(sum(total_amount), 2) AS revenue
                    FROM main.fct_trips
                    GROUP BY 1
                    ORDER BY 1
                    """
                )
            )

            _, duration_hist = _rows_as_dicts(
                con.execute(
                    """
                    SELECT
                        bucket_label,
                        sort_key,
                        count(*) AS trips
                    FROM (
                        SELECT
                            CASE
                                WHEN duration_minutes < 5 THEN '0–5m'
                                WHEN duration_minutes < 10 THEN '5–10m'
                                WHEN duration_minutes < 15 THEN '10–15m'
                                WHEN duration_minutes < 25 THEN '15–25m'
                                WHEN duration_minutes < 40 THEN '25–40m'
                                ELSE '40m+'
                            END AS bucket_label,
                            CASE
                                WHEN duration_minutes < 5 THEN 1
                                WHEN duration_minutes < 10 THEN 2
                                WHEN duration_minutes < 15 THEN 3
                                WHEN duration_minutes < 25 THEN 4
                                WHEN duration_minutes < 40 THEN 5
                                ELSE 6
                            END AS sort_key
                        FROM main.fct_trips
                    )
                    GROUP BY 1, 2
                    ORDER BY 2
                    """
                )
            )

            _, fare_hist = _rows_as_dicts(
                con.execute(
                    """
                    SELECT bucket_label, sort_key, count(*) AS trips
                    FROM (
                        SELECT
                            CASE
                                WHEN total_amount < 10 THEN '<$10'
                                WHEN total_amount < 15 THEN '$10–15'
                                WHEN total_amount < 20 THEN '$15–20'
                                WHEN total_amount < 30 THEN '$20–30'
                                WHEN total_amount < 50 THEN '$30–50'
                                ELSE '$50+'
                            END AS bucket_label,
                            CASE
                                WHEN total_amount < 10 THEN 1
                                WHEN total_amount < 15 THEN 2
                                WHEN total_amount < 20 THEN 3
                                WHEN total_amount < 30 THEN 4
                                WHEN total_amount < 50 THEN 5
                                ELSE 6
                            END AS sort_key
                        FROM main.fct_trips
                    )
                    GROUP BY 1, 2
                    ORDER BY 2
                    """
                )
            )

            _, top_zones = _rows_as_dicts(
                con.execute(
                    """
                    SELECT
                        coalesce(pickup_zone, 'Unknown') AS zone,
                        coalesce(pickup_borough, 'Unknown') AS borough,
                        count(*) AS trips,
                        round(sum(total_amount), 2) AS revenue
                    FROM main.fct_trips
                    GROUP BY 1, 2
                    ORDER BY trips DESC, revenue DESC
                    LIMIT 10
                    """
                )
            )

            # Filterable fct_trips table
            borough_filter = (params.get("borough") or [""])[0].strip()
            hour_filter = (params.get("hour") or [""])[0].strip()
            search = (params.get("search") or [""])[0].strip().lower()
            sort_col = (params.get("sort") or ["trip_id"])[0]
            sort_dir = "DESC" if (params.get("dir") or ["asc"])[0].lower() == "desc" else "ASC"
            allowed_sort = {
                "trip_id": "trip_id",
                "pickup_at": "pickup_at",
                "pickup_borough": "pickup_borough",
                "pickup_zone": "pickup_zone",
                "dropoff_zone": "dropoff_zone",
                "trip_distance": "trip_distance",
                "duration_minutes": "duration_minutes",
                "tip_amount": "tip_amount",
                "total_amount": "total_amount",
                "passenger_count": "passenger_count",
            }
            order_expr = allowed_sort.get(sort_col, "trip_id")
            try:
                limit = max(1, min(200, int((params.get("limit") or ["50"])[0])))
            except ValueError:
                limit = 50
            try:
                offset = max(0, int((params.get("offset") or ["0"])[0]))
            except ValueError:
                offset = 0

            where_parts: list[str] = []
            sql_params: list[Any] = []
            if borough_filter and borough_filter != "ALL":
                where_parts.append("pickup_borough = ?")
                sql_params.append(borough_filter)
            if hour_filter and hour_filter != "ALL":
                try:
                    where_parts.append("pickup_hour = ?")
                    sql_params.append(int(hour_filter))
                except ValueError:
                    pass
            if search:
                where_parts.append(
                    "(lower(coalesce(pickup_zone,'')) LIKE ? OR lower(coalesce(dropoff_zone,'')) LIKE ? OR lower(coalesce(pickup_borough,'')) LIKE ?)"
                )
                like = f"%{search}%"
                sql_params.extend([like, like, like])
            where_sql = f"WHERE {' AND '.join(where_parts)}" if where_parts else ""

            total_matching = int(
                con.execute(f"SELECT count(*) FROM main.fct_trips {where_sql}", sql_params).fetchone()[0]
            )
            trips_cur = con.execute(
                f"""
                SELECT
                    trip_id,
                    pickup_at,
                    pickup_hour,
                    pickup_borough,
                    pickup_zone,
                    dropoff_zone,
                    passenger_count,
                    round(trip_distance, 2) AS trip_distance,
                    round(duration_minutes, 1) AS duration_minutes,
                    round(fare_amount, 2) AS fare_amount,
                    round(tip_amount, 2) AS tip_amount,
                    round(total_amount, 2) AS total_amount
                FROM main.fct_trips
                {where_sql}
                ORDER BY {order_expr} {sort_dir}
                LIMIT ? OFFSET ?
                """,
                [*sql_params, limit, offset],
            )
            trip_cols, trip_rows = _rows_as_dicts(trips_cur)

            return {
                "exists": True,
                "agg_borough_hourly": agg_rows,
                "boroughs": borough_rows,
                "hourly": hourly_rows,
                "duration_hist": duration_hist,
                "fare_hist": fare_hist,
                "top_zones": top_zones,
                "trips": {
                    "columns": trip_cols,
                    "rows": trip_rows,
                    "total": total_matching,
                    "limit": limit,
                    "offset": offset,
                },
            }

    def get_runs(self) -> dict[str, Any]:
        with self.lock:
            cur = self.con.execute(
                f"""
                SELECT
                    run_id,
                    task,
                    status,
                    attempts,
                    started_at,
                    ended_at,
                    round(epoch_ms(ended_at) - epoch_ms(started_at), 1) AS duration_ms,
                    detail
                FROM {META_SCHEMA}.runs
                ORDER BY ended_at DESC
                LIMIT 200
                """
            )
            _, rows = _rows_as_dicts(cur)

            grouped_map: dict[str, dict[str, Any]] = {}
            for row in rows:
                rid = row["run_id"]
                if rid not in grouped_map:
                    grouped_map[rid] = {
                        "run_id": rid,
                        "started_at": row["started_at"],
                        "ended_at": row["ended_at"],
                        "status": "ok",
                        "total_ms": 0.0,
                        "tasks": [],
                    }
                g = grouped_map[rid]
                g["tasks"].append(row)
                g["total_ms"] = round(g["total_ms"] + float(row["duration_ms"] or 0), 1)
                if row["started_at"] and (g["started_at"] is None or row["started_at"] < g["started_at"]):
                    g["started_at"] = row["started_at"]
                if row["ended_at"] and (g["ended_at"] is None or row["ended_at"] > g["ended_at"]):
                    g["ended_at"] = row["ended_at"]
                if row["status"] != "ok":
                    g["status"] = "failed"

            grouped = list(grouped_map.values())
            for g in grouped:
                task_order = {"ingest": 0, "build": 1, "check": 2}
                g["tasks"].sort(key=lambda t: (task_order.get(t["task"], 99), t["started_at"] or ""))

            return {"runs": grouped, "rows": rows}

    def get_table_preview(self, params: dict[str, list[str]]) -> dict[str, Any]:
        schema = (params.get("schema") or ["main"])[0]
        name = (params.get("name") or [""])[0]
        try:
            limit = max(1, min(500, int((params.get("limit") or ["100"])[0])))
        except ValueError:
            limit = 100
        try:
            offset = max(0, int((params.get("offset") or ["0"])[0]))
        except ValueError:
            offset = 0

        if schema not in ALLOWED_SCHEMAS:
            raise ValueError(f"schema not allowed: {schema}")

        with self.lock:
            con = self.con
            if not table_exists(con, schema, name):
                raise FileNotFoundError(f"table not found: {schema}.{name}")
            total = int(con.execute(f'SELECT count(*) FROM "{schema}"."{name}"').fetchone()[0])
            cur = con.execute(f'SELECT * FROM "{schema}"."{name}" LIMIT ? OFFSET ?', [limit, offset])
            cols, rows = _rows_as_lists(cur)
            col_types = [
                {"name": r[0], "type": r[1]}
                for r in con.execute(
                    """
                    SELECT column_name, data_type
                    FROM information_schema.columns
                    WHERE table_schema = ? AND table_name = ?
                    ORDER BY ordinal_position
                    """,
                    [schema, name],
                ).fetchall()
            ]
            return {
                "schema": schema,
                "name": name,
                "total": total,
                "limit": limit,
                "offset": offset,
                "columns": cols,
                "column_types": col_types,
                "rows": rows,
            }

    def action_run(self, body: dict[str, Any]) -> dict[str, Any]:
        force = bool(body.get("force", False))
        raw_select = body.get("select") or []
        select = set(raw_select) if raw_select else None
        try:
            retries = max(0, min(5, int(body.get("retries", 2))))
        except (TypeError, ValueError):
            retries = 2

        with self.lock:
            con = self.con
            before_load = ingest_mod.load_revision(con) if select else None

            def raw_reloaded() -> bool:
                return bool(select) and (force or ingest_mod.load_revision(con) != before_load)

            check_detail_holder: dict[str, list[dict[str, Any]]] = {"checks": []}
            ingest_holder: dict[str, list[dict[str, Any]]] = {"loads": []}
            build_holder: dict[str, list[str]] = {"ran": []}

            def _do_ingest():
                res = ingest_mod.load_all(con, force=force)
                ingest_holder["loads"] = [
                    {
                        "source": r.source,
                        "loaded": r.loaded,
                        "rejected": r.rejected,
                        "skipped": r.skipped,
                    }
                    for r in res
                ]
                return res

            def _do_build():
                ran = models_mod.build(con, self.models_dir, select, refresh_all=raw_reloaded())
                build_holder["ran"] = ran
                return ran

            def _do_check():
                detailed = self._run_checks_detailed(con, limit=50)
                check_detail_holder["checks"] = detailed
                failed = [c for c in detailed if not c["ok"]]
                if failed:
                    details = "; ".join(
                        f"{c['name']} ({c['failures']} rows) {c['description']}" for c in failed
                    )
                    raise RuntimeError(details)
                return detailed

            tasks = [
                Task("ingest", _do_ingest, retries=retries),
                Task("build", _do_build, retries=retries, depends=("ingest",)),
                Task("check", _do_check, retries=0, depends=("build",)),
            ]
            try:
                results = run_tasks(con, tasks)
                return {
                    "ok": True,
                    "error": None,
                    "tasks": [
                        {"name": r.name, "seconds": r.seconds, "attempts": r.attempts, "status": "ok"}
                        for r in results
                    ],
                    "loads": ingest_holder["loads"],
                    "raw_reload_full_build": raw_reloaded(),
                    "built": build_holder["ran"],
                    "checks": check_detail_holder["checks"],
                }
            except TaskFailed as exc:
                return {
                    "ok": False,
                    "error": str(exc),
                    "tasks": [],
                    "loads": ingest_holder["loads"],
                    "built": build_holder["ran"],
                    "checks": check_detail_holder["checks"],
                }

    def action_ingest(self, body: dict[str, Any]) -> dict[str, Any]:
        force = bool(body.get("force", False))
        source_name = body.get("source")
        with self.lock:
            if source_name:
                source = ingest_mod.SOURCES.get(source_name)
                if not source:
                    raise ValueError(f"unknown source: {source_name}")
                results = [ingest_mod.load(self.con, source, force=force)]
            else:
                results = ingest_mod.load_all(self.con, force=force)
            return {
                "ok": True,
                "loads": [
                    {
                        "source": r.source,
                        "loaded": r.loaded,
                        "rejected": r.rejected,
                        "skipped": r.skipped,
                    }
                    for r in results
                ],
            }

    def action_build(self, body: dict[str, Any]) -> dict[str, Any]:
        raw_select = body.get("select") or []
        select = set(raw_select) if raw_select else None
        with self.lock:
            t0 = time.monotonic()
            ran = models_mod.build(self.con, self.models_dir, select)
            elapsed = round(time.monotonic() - t0, 3)
            return {
                "ok": True,
                "seconds": elapsed,
                "ran": [{"name": name, "rows": row_count(self.con, "main", name)} for name in ran],
            }

    def action_check(self) -> dict[str, Any]:
        with self.lock:
            t0 = time.monotonic()
            detailed = self._run_checks_detailed(self.con, limit=100)
            elapsed = round(time.monotonic() - t0, 3)
            return {
                "ok": all(c["ok"] for c in detailed),
                "seconds": elapsed,
                "checks": detailed,
            }

    def action_query(self, body: dict[str, Any]) -> dict[str, Any]:
        sql = str(body.get("sql") or "").strip()
        if not sql:
            raise ValueError("query is empty")
        cleaned = _strip_sql_comments(sql).rstrip(";").strip()
        if not READ_ONLY_PREFIX_RE.match(cleaned):
            raise ValueError(
                "Only read-only queries are allowed here (SELECT, WITH, DESCRIBE, SHOW, SUMMARIZE, EXPLAIN, PRAGMA, VALUES, TABLE)."
            )
        if ";" in cleaned:
            raise ValueError("Only a single SQL statement is allowed per query.")

        with self.lock:
            con = self.con
            t0 = time.monotonic()
            con.execute("BEGIN TRANSACTION")
            try:
                cur = con.execute(cleaned)
                limit = 500
                cols, rows = _rows_as_lists(cur, limit=limit + 1)
                truncated = len(rows) > limit
                rows = rows[:limit]
            finally:
                con.execute("ROLLBACK")
            elapsed_ms = round((time.monotonic() - t0) * 1000, 1)
            return {
                "ok": True,
                "columns": cols,
                "rows": rows,
                "row_count": len(rows),
                "truncated": truncated,
                "duration_ms": elapsed_ms,
            }

    def action_simulate_check_break(self, body: dict[str, Any]) -> dict[str, Any]:
        scenario = str(body.get("scenario") or "negative_total")
        scenarios = {
            "negative_total": {
                "label": "Negative total (-$5.00)",
                "sql": (
                    "INSERT INTO main.fct_trips (trip_id, pickup_at, dropoff_at, total_amount, "
                    "duration_minutes, pickup_location_id, pickup_borough, pickup_zone) "
                    "VALUES (999999, now(), now(), -5.0, 10.0, 1, 'Manhattan', 'Simulated')"
                ),
                "summary": "Inserts a synthetic trip with total_amount = -5.0 into main.fct_trips inside a rolled-back transaction.",
            },
            "unknown_zone": {
                "label": "Unknown pickup zone (ID 99999)",
                "sql": (
                    "INSERT INTO main.fct_trips (trip_id, pickup_at, dropoff_at, total_amount, "
                    "duration_minutes, pickup_location_id, pickup_borough, pickup_zone) "
                    "VALUES (999998, now(), now(), 12.5, 10.0, 99999, NULL, NULL)"
                ),
                "summary": "Inserts a synthetic trip referencing nonexistent location ID 99999 inside a rolled-back transaction.",
            },
            "over_duration": {
                "label": "Duration over 6 hours (420 min)",
                "sql": (
                    "INSERT INTO main.fct_trips (trip_id, pickup_at, dropoff_at, total_amount, "
                    "duration_minutes, pickup_location_id, pickup_borough, pickup_zone) "
                    "VALUES (999997, now(), now(), 45.0, 420.0, 1, 'Manhattan', 'Simulated')"
                ),
                "summary": "Inserts a synthetic trip lasting 420 minutes (> 360 min limit) inside a rolled-back transaction.",
            },
        }
        if scenario not in scenarios:
            raise ValueError(f"unknown scenario: {scenario}")
        spec = scenarios[scenario]

        with self.lock:
            con = self.con
            if not table_exists(con, "main", "fct_trips"):
                raise ValueError("Run the pipeline first so main.fct_trips exists.")
            con.execute("BEGIN TRANSACTION")
            try:
                con.execute(spec["sql"])
                results = self._run_checks_detailed(con, limit=25)
            finally:
                con.execute("ROLLBACK")
            failed = [c for c in results if not c["ok"]]
            return {
                "ok": True,
                "scenario": scenario,
                "label": spec["label"],
                "summary": spec["summary"],
                "rolled_back": True,
                "failed_count": len(failed),
                "failed_checks": failed,
                "all_checks": results,
            }

    def action_simulate_ingest_row(self, body: dict[str, Any]) -> dict[str, Any]:
        source_name = str(body.get("source") or "trips")
        source = ingest_mod.SOURCES.get(source_name)
        if not source:
            raise ValueError(f"unknown source: {source_name}")
        row = body.get("row") or {}

        # Build a single-row TEMP view in an isolated in-memory DuckDB instance.
        mem = duckdb.connect(":memory:")
        try:
            col_defs = ", ".join(f"{col} VARCHAR" for col in source.types)
            placeholders = ", ".join("?" for _ in source.types)
            params = [
                None if row.get(col) in (None, "") else str(row.get(col))
                for col in source.types
            ]
            mem.execute(f"CREATE TEMP TABLE _stage ({col_defs})")
            mem.execute(f"INSERT INTO _stage VALUES ({placeholders})", params)
            valid = source.valid_sql()
            is_valid = bool(mem.execute(f"SELECT ({valid}) FROM _stage").fetchone()[0])
            reason = mem.execute(f"SELECT {source.reason_sql()} FROM _stage").fetchone()[0]
            cast_cur = mem.execute(f"SELECT {source.cast_sql()} FROM _stage")
            cast_cols = [d[0] for d in cast_cur.description]
            cast_vals = cast_cur.fetchone()
            fields = []
            for (orig_col, typ), low_col, cast_val in zip(source.types.items(), cast_cols, cast_vals):
                raw_val = row.get(orig_col)
                raw_is_empty = raw_val in (None, "")
                fields.append(
                    {
                        "column": orig_col,
                        "target_column": low_col,
                        "type": typ,
                        "required": orig_col in source.required,
                        "raw": raw_val,
                        "cast": _json_safe(cast_val),
                        "cast_failed": (not raw_is_empty and cast_val is None) or (orig_col in source.required and cast_val is None),
                    }
                )
            return {
                "ok": True,
                "source": source.table,
                "accepted": is_valid,
                "destination": f"raw.{source.table}" if is_valid else f"raw.{source.table}__rejected",
                "reject_reason": None if is_valid else reason,
                "fields": fields,
            }
        finally:
            mem.close()

    def action_simulate_retry(self, body: dict[str, Any]) -> dict[str, Any]:
        try:
            fail_times = max(0, min(5, int(body.get("fail_times", 2))))
        except (TypeError, ValueError):
            fail_times = 2
        try:
            retries = max(0, min(5, int(body.get("retries", 3))))
        except (TypeError, ValueError):
            retries = 3
        try:
            backoff_ms = max(0, min(250, int(body.get("backoff_ms", 40))))
        except (TypeError, ValueError):
            backoff_ms = 40

        mem = connect(":memory:")
        events: list[dict[str, Any]] = []
        state = {"count": 0}
        t_start = time.monotonic()

        def flaky():
            state["count"] += 1
            n = state["count"]
            elapsed_ms = round((time.monotonic() - t_start) * 1000, 1)
            if n <= fail_times:
                delay_ms = round(backoff_ms * (2 ** (n - 1)), 1) if n <= retries else 0
                events.append(
                    {
                        "attempt": n,
                        "outcome": "error",
                        "elapsed_ms": elapsed_ms,
                        "next_backoff_ms": delay_ms,
                        "message": f"Simulated transient failure #{n}",
                    }
                )
                raise RuntimeError(f"Simulated transient failure #{n}")
            events.append(
                {
                    "attempt": n,
                    "outcome": "ok",
                    "elapsed_ms": elapsed_ms,
                    "next_backoff_ms": 0,
                    "message": "Task succeeded",
                }
            )
            return "ok"

        task = Task("flaky_demo", flaky, retries=retries, backoff=backoff_ms / 1000.0)
        try:
            results = run_tasks(mem, [task], run_id="sim-retry")
            status = "ok"
            error = None
            attempts = results[0].attempts
            seconds = results[0].seconds
        except TaskFailed as exc:
            status = "failed"
            error = str(exc)
            attempts = state["count"]
            seconds = round(time.monotonic() - t_start, 3)

        _, logged = _rows_as_dicts(
            mem.execute("SELECT run_id, task, status, attempts, started_at, ended_at, detail FROM meta.runs")
        )
        mem.close()
        return {
            "ok": status == "ok",
            "status": status,
            "error": error,
            "attempts": attempts,
            "seconds": seconds,
            "fail_times": fail_times,
            "retries": retries,
            "backoff_ms": backoff_ms,
            "events": events,
            "logged_row": logged[0] if logged else None,
        }


def make_handler(app: WeftAppState):
    class Handler(BaseHTTPRequestHandler):
        server_version = "weft-ui/0.1"

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            # Keep terminal output quiet except for startup line and errors.
            return

        def _send_json(self, payload: Any, status: int = HTTPStatus.OK) -> None:
            raw = json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(raw)

        def _send_static(self, rel_path: str) -> None:
            if rel_path in ("", "/"):
                rel_path = "index.html"
            target = (STATIC_DIR / rel_path.lstrip("/")).resolve()
            if not str(target).startswith(str(STATIC_DIR.resolve())) or not target.is_file():
                self._send_json({"error": "not found"}, HTTPStatus.NOT_FOUND)
                return
            mime, _ = mimetypes.guess_type(target.name)
            data = target.read_bytes()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", f"{mime or 'application/octet-stream'}; charset=utf-8" if (mime or "").startswith("text/") or target.suffix in (".js", ".css", ".html", ".svg", ".json") else (mime or "application/octet-stream"))
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)

        def _read_body(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length") or "0")
            if length == 0:
                return {}
            raw = self.rfile.read(length)
            if not raw:
                return {}
            return json.loads(raw.decode("utf-8"))

        def do_GET(self) -> None:  # noqa: N802
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path
            params = urllib.parse.parse_qs(parsed.query)
            try:
                if path == "/api/overview":
                    self._send_json(app.get_overview())
                elif path == "/api/sources":
                    self._send_json(app.get_sources())
                elif path == "/api/models":
                    self._send_json(app.get_models())
                elif path == "/api/checks":
                    self._send_json(app.get_checks())
                elif path == "/api/quarantine":
                    self._send_json(app.get_quarantine())
                elif path == "/api/analytics":
                    self._send_json(app.get_analytics(params))
                elif path == "/api/runs":
                    self._send_json(app.get_runs())
                elif path == "/api/table":
                    self._send_json(app.get_table_preview(params))
                else:
                    self._send_static(path)
            except FileNotFoundError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.NOT_FOUND)
            except ValueError as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
            except Exception as exc:  # noqa: BLE001
                self._send_json({"error": str(exc)}, HTTPStatus.INTERNAL_SERVER_ERROR)

        def do_POST(self) -> None:  # noqa: N802
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path
            try:
                body = self._read_body()
                if path == "/api/run":
                    self._send_json(app.action_run(body))
                elif path == "/api/ingest":
                    self._send_json(app.action_ingest(body))
                elif path == "/api/build":
                    self._send_json(app.action_build(body))
                elif path == "/api/check":
                    self._send_json(app.action_check())
                elif path == "/api/query":
                    self._send_json(app.action_query(body))
                elif path == "/api/simulate/check-break":
                    self._send_json(app.action_simulate_check_break(body))
                elif path == "/api/simulate/ingest-row":
                    self._send_json(app.action_simulate_ingest_row(body))
                elif path == "/api/simulate/retry":
                    self._send_json(app.action_simulate_retry(body))
                else:
                    self._send_json({"error": "not found"}, HTTPStatus.NOT_FOUND)
            except (ValueError, models_mod.ModelError, json.JSONDecodeError) as exc:
                self._send_json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
            except Exception as exc:  # noqa: BLE001
                self._send_json({"error": str(exc)}, HTTPStatus.INTERNAL_SERVER_ERROR)

    return Handler


def serve(
    warehouse: str | pathlib.Path,
    models_dir: str | pathlib.Path,
    checks_dir: str | pathlib.Path,
    host: str = "127.0.0.1",
    port: int = 8765,
    open_browser: bool = False,
) -> None:
    app = WeftAppState(warehouse=warehouse, models_dir=models_dir, checks_dir=checks_dir)
    server = ThreadingHTTPServer((host, port), make_handler(app))
    url = f"http://{host}:{server.server_address[1]}"
    print(f"weft ui running at {url}  (warehouse: {warehouse})")
    print("press Ctrl+C to stop")
    if open_browser:
        threading.Timer(0.3, lambda: webbrowser.open(url)).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nstopping weft ui...")
    finally:
        server.server_close()
        app.close()
