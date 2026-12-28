"""Loading: typed, idempotent, and honest about the rows it could not use.

Every load reads the CSV as text first, casts with TRY_CAST, and splits the
result into a clean table and a rejected table carrying the reason each row was
dropped. A file is loaded once: the manifest records its SHA-256, and a second
load of the same bytes is a no-op unless the caller forces it.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import pathlib
from dataclasses import dataclass, field

import duckdb

from .warehouse import META_SCHEMA, RAW_SCHEMA

ROOT = pathlib.Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class Source:
    """One CSV and the shape the warehouse expects it to have."""

    table: str
    path: pathlib.Path
    types: dict[str, str]
    required: tuple[str, ...] = field(default=())

    def cast_sql(self) -> str:
        return ",\n        ".join(
            f"TRY_CAST({col} AS {typ}) AS {col.lower()}" for col, typ in self.types.items()
        )

    def valid_sql(self) -> str:
        if not self.required:
            return "TRUE"
        return " AND ".join(
            f"TRY_CAST({col} AS {self.types[col]}) IS NOT NULL" for col in self.required
        )

    def reason_sql(self) -> str:
        if not self.required:
            return "'ok'"
        parts = [
            f"WHEN TRY_CAST({col} AS {self.types[col]}) IS NULL THEN '{col.lower()}_not_castable'"
            for col in self.required
        ]
        return "CASE " + " ".join(parts) + " ELSE 'ok' END"


@dataclass(frozen=True)
class LoadResult:
    source: str
    loaded: int
    rejected: int
    skipped: bool


TRIPS = Source(
    table="trips",
    path=ROOT / "data" / "trips_sample.csv",
    types={
        "VendorID": "INTEGER",
        "tpep_pickup_datetime": "TIMESTAMP",
        "tpep_dropoff_datetime": "TIMESTAMP",
        "passenger_count": "INTEGER",
        "trip_distance": "DOUBLE",
        "RatecodeID": "INTEGER",
        "store_and_fwd_flag": "VARCHAR",
        "PULocationID": "INTEGER",
        "DOLocationID": "INTEGER",
        "payment_type": "INTEGER",
        "fare_amount": "DOUBLE",
        "extra": "DOUBLE",
        "mta_tax": "DOUBLE",
        "tip_amount": "DOUBLE",
        "tolls_amount": "DOUBLE",
        "improvement_surcharge": "DOUBLE",
        "total_amount": "DOUBLE",
        "congestion_surcharge": "DOUBLE",
    },
    required=(
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "PULocationID",
        "DOLocationID",
        "fare_amount",
        "total_amount",
    ),
)

ZONES = Source(
    table="zones",
    path=ROOT / "data" / "taxi_zone_lookup.csv",
    types={
        "locationid": "INTEGER",
        "borough": "VARCHAR",
        "zone": "VARCHAR",
        "service_zone": "VARCHAR",
    },
    required=("locationid", "borough"),
)

SOURCES = {s.table: s for s in (TRIPS, ZONES)}


def sha256_of(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 16), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _already_loaded(con: duckdb.DuckDBPyConnection, source: Source, digest: str) -> bool:
    row = con.execute(
        f"SELECT sha256 FROM {META_SCHEMA}.loads WHERE source = ?", [source.table]
    ).fetchone()
    return bool(row) and row[0] == digest


def load(con: duckdb.DuckDBPyConnection, source: Source, force: bool = False) -> LoadResult:
    if not source.path.exists():
        raise FileNotFoundError(f"{source.table}: no such file {source.path}")

    digest = sha256_of(source.path)
    if not force and _already_loaded(con, source, digest):
        return LoadResult(source.table, 0, 0, skipped=True)

    con.execute("DROP VIEW IF EXISTS _stage")
    # The path goes into the statement rather than a parameter: DuckDB cannot
    # prepare a CREATE VIEW.
    path = str(source.path).replace("'", "''")
    con.execute(
        f"CREATE TEMP VIEW _stage AS SELECT * FROM read_csv('{path}', header=true, all_varchar=true)"
    )

    valid = source.valid_sql()
    con.execute(
        f"CREATE OR REPLACE TABLE {RAW_SCHEMA}.{source.table} AS "
        f"SELECT {source.cast_sql()} FROM _stage WHERE {valid}"
    )
    con.execute(
        f"CREATE OR REPLACE TABLE {RAW_SCHEMA}.{source.table}__rejected AS "
        f"SELECT *, {source.reason_sql()} AS reject_reason FROM _stage WHERE NOT ({valid})"
    )

    loaded = con.execute(f"SELECT count(*) FROM {RAW_SCHEMA}.{source.table}").fetchone()[0]
    rejected = con.execute(
        f"SELECT count(*) FROM {RAW_SCHEMA}.{source.table}__rejected"
    ).fetchone()[0]

    con.execute(f"DELETE FROM {META_SCHEMA}.loads WHERE source = ?", [source.table])
    con.execute(
        f"INSERT INTO {META_SCHEMA}.loads VALUES (?, ?, ?, ?, ?, ?)",
        [source.table, source.table, digest, loaded, rejected, dt.datetime.now()],
    )
    return LoadResult(source.table, loaded, rejected, skipped=False)


def load_revision(con: duckdb.DuckDBPyConnection) -> list[tuple[str, str, dt.datetime]]:
    """Snapshot the manifest, including forced reloads of unchanged bytes."""
    return con.execute(
        f"SELECT source, sha256, loaded_at FROM {META_SCHEMA}.loads ORDER BY source"
    ).fetchall()


def load_all(con: duckdb.DuckDBPyConnection, force: bool = False) -> list[LoadResult]:
    return [load(con, source, force=force) for source in SOURCES.values()]
