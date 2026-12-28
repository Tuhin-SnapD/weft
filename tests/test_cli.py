"""Selected runs preserve reconciliation after raw data changes."""

from dataclasses import replace
import pathlib
import shutil

import duckdb

from weft import ingest
from weft.cli import main

ROOT = pathlib.Path(__file__).resolve().parent.parent


def test_selected_run_reconciles_appended_rows_and_reuses_current_prerequisites(
    tmp_path, monkeypatch, capsys
):
    sample = tmp_path / "trips.csv"
    shutil.copyfile(ROOT / "data" / "trips_sample.csv", sample)
    monkeypatch.setitem(ingest.SOURCES, "trips", replace(ingest.TRIPS, path=sample))
    warehouse = tmp_path / "selected.duckdb"

    def run(*args, retries=0):
        return main(["run", "--warehouse", str(warehouse), "--retries", str(retries), *args])

    def snapshot():
        with duckdb.connect(str(warehouse)) as con:
            return (
                con.execute("SELECT count(*) FROM main.stg_trips").fetchone()[0],
                con.execute("SELECT count(*) FROM main.fct_trips").fetchone()[0],
                con.execute("SELECT count(*) FROM main.trips_quarantine").fetchone()[0],
                con.execute("SELECT sum(trips) FROM main.agg_borough_hourly").fetchone()[0],
                con.execute("SELECT source, sha256, loaded_at FROM meta.loads ORDER BY source").fetchall(),
            )

    assert run() == 0
    before = snapshot()
    assert before[:4] == (266, 262, 4, 262)
    valid_line = sample.read_bytes().splitlines()[1]
    with sample.open("ab") as csv:
        separator = b"\r\n" if b"\r\n" in sample.read_bytes() else b"\n"
        csv.write(separator + valid_line)
    assert run("--select", "stg_trips") == 0
    after = snapshot()
    assert after[:4] == (267, 263, 4, 263)
    assert after[4][0] != before[4][0]
    assert after[4][1] == before[4][1]
    assert "raw inputs reloaded" in capsys.readouterr().out.lower()

    with duckdb.connect(str(warehouse)) as con:
        con.execute("ALTER TABLE main.stg_trips ADD COLUMN preserved INTEGER DEFAULT 42")
    assert run("--select", "fct_trips") == 0
    assert snapshot() == after
    assert "raw inputs reloaded" not in capsys.readouterr().out.lower()
    with duckdb.connect(str(warehouse)) as con:
        assert con.execute("SELECT min(preserved) FROM main.stg_trips").fetchone()[0] == 42

    with sample.open("ab") as csv:
        separator = b"\r\n" if b"\r\n" in sample.read_bytes() else b"\n"
        csv.write(separator + valid_line)
    # A retry can skip the input that was reloaded successfully in the first
    # (failed) attempt. Compare the manifest to the start of the whole run.
    load_all = ingest.load_all
    attempts = 0

    def partial_failure(con, force=False):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            ingest.load(con, ingest.SOURCES["trips"], force=force)
            raise RuntimeError("simulated failure after the trips reload")
        return load_all(con, force=force)

    monkeypatch.setattr(ingest, "load_all", partial_failure)
    assert run("--select", "fct_trips", retries=1) == 0
    assert snapshot()[:4] == (268, 264, 4, 264)
    assert attempts == 2
    with duckdb.connect(str(warehouse)) as con:
        assert "preserved" not in {
            row[0] for row in con.execute("DESCRIBE main.stg_trips").fetchall()
        }
        assert con.execute(
            "SELECT count(*) FROM meta.runs WHERE status = 'ok' AND attempts = 1"
        ).fetchone()[0] == 11
        assert con.execute("SELECT count(*) FROM meta.runs WHERE task = 'ingest' AND status = 'ok' AND attempts = 2").fetchone()[0] == 1
        assert con.execute("SELECT count(*) FROM meta.runs").fetchone()[0] == 12
