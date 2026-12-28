import pathlib

import pytest

from weft.ui import WeftAppState, _strip_sql_comments

ROOT = pathlib.Path(__file__).resolve().parent.parent


@pytest.fixture
def app(tmp_path):
    state = WeftAppState(
        warehouse=tmp_path / "ui_test.duckdb",
        models_dir=ROOT / "models",
        checks_dir=ROOT / "checks",
    )
    yield state
    state.close()


def test_ui_full_pipeline_and_read_endpoints(app):
    # Empty warehouse overview still works cleanly
    empty_ov = app.get_overview()
    assert empty_ov["reconciliation"]["staged"] == 0

    # Run pipeline through UI backend
    run_res = app.action_run({"force": False, "retries": 1})
    assert run_res["ok"] is True
    assert [t["name"] for t in run_res["tasks"]] == ["ingest", "build", "check"]

    # Overview reflects reconciled sample data
    ov = app.get_overview()
    assert ov["reconciliation"] == {
        "staged": 266,
        "clean": 262,
        "quarantined": 4,
        "reconciled": True,
        "has_data": True,
    }
    assert ov["checks_summary"]["ok"] == ov["checks_summary"]["total"] > 0

    # Sources report SHA-256 up-to-date
    sources = app.get_sources()["sources"]
    assert len(sources) == 2
    assert all(s["is_up_to_date"] for s in sources)

    # Idempotent ingest skips both
    ing = app.action_ingest({"force": False})
    assert all(l["skipped"] for l in ing["loads"])

    # Models DAG has expected layers & order
    models_info = app.get_models()
    by_name = {m["name"]: m for m in models_info["models"]}
    assert by_name["stg_trips"]["layer"] < by_name["trips_quarantine"]["layer"]
    assert by_name["trips_quarantine"]["layer"] < by_name["fct_trips"]["layer"]
    assert by_name["fct_trips"]["layer"] < by_name["agg_borough_hourly"]["layer"]

    # Selective build reuses existing upstream tables and rebuilds downstream.
    built = app.action_build({"select": ["fct_trips"]})
    ran_names = [r["name"] for r in built["ran"]]
    assert ran_names == ["fct_trips", "agg_borough_hourly"]

    # Quarantine & analytics endpoints
    q = app.get_quarantine()
    assert len(q["rows"]) == 4
    analytics = app.get_analytics({"borough": ["Manhattan"], "limit": ["10"]})
    assert analytics["exists"] is True
    assert analytics["trips"]["total"] == 221
    assert len(analytics["trips"]["rows"]) == 10

    # Runs endpoint groups by run_id
    runs = app.get_runs()
    assert len(runs["runs"]) == 1
    assert len(runs["runs"][0]["tasks"]) == 3


def test_ui_selected_run_reports_full_refresh_only_when_raw_inputs_reload(app):
    initial = app.action_run({"select": ["fct_trips"]})
    assert initial["ok"]
    assert initial["raw_reload_full_build"]
    assert set(initial["built"]) == {
        "stg_trips", "dim_zones", "trips_quarantine", "fct_trips", "agg_borough_hourly"
    }

    unchanged = app.action_run({"select": ["fct_trips"]})
    assert unchanged["ok"]
    assert not unchanged["raw_reload_full_build"]
    assert all(load["skipped"] for load in unchanged["loads"])
    assert unchanged["built"] == ["fct_trips", "agg_borough_hourly"]

    forced = app.action_run({"select": ["fct_trips"], "force": True})
    assert forced["ok"]
    assert forced["raw_reload_full_build"]
    assert forced["built"] == initial["built"]
    assert all(not load["skipped"] for load in forced["loads"])


def test_ui_sql_workbench_is_read_only(app):
    app.action_run({})
    res = app.action_query({"sql": "SELECT count(*) AS n FROM main.fct_trips"})
    assert res["columns"] == ["n"]
    assert res["rows"] == [[262]]

    literal_res = app.action_query(
        {"sql": "SELECT '--' AS line_marker, '/* body */' AS block_marker"}
    )
    assert literal_res["rows"] == [["--", "/* body */"]]

    with pytest.raises(ValueError, match="read-only"):
        app.action_query({"sql": "DROP TABLE main.fct_trips"})
    with pytest.raises(ValueError, match="single SQL statement"):
        app.action_query({"sql": "SELECT 1; SELECT 2"})
    with pytest.raises(ValueError, match="single SQL statement"):
        app.action_query({"sql": "SELECT 1 -- ; DROP TABLE main.fct_trips"})

    # Confirm table intact
    assert app.get_overview()["reconciliation"]["clean"] == 262


@pytest.mark.parametrize("size", [0, 500, 501, 10_000])
def test_query_fetches_at_most_one_row_beyond_the_display_limit(app, monkeypatch, size):
    con = app.con

    class CountingCursor:
        fetched = 0

        def execute(self, sql):
            con.execute(sql)
            self.description = con.description
            return self

        def fetchall(self):
            rows = con.fetchall()
            self.fetched += len(rows)
            return rows

        def fetchmany(self, count):
            rows = con.fetchmany(count)
            self.fetched += len(rows)
            return rows

    cursor = CountingCursor()
    with monkeypatch.context() as patch:
        patch.setattr(app, "con", cursor)
        result = app.action_query({"sql": f"SELECT i FROM range({size}) t(i) ORDER BY i"})

    assert result["columns"] == ["i"]
    assert result["rows"] == [[i] for i in range(min(size, 500))]
    assert result["row_count"] == min(size, 500)
    assert result["truncated"] is (size > 500)
    assert cursor.fetched <= 501


def test_strip_sql_comments_preserves_quoted_markers():
    sql = "SELECT '--', 'can''t /* split */', \"name--part\", $$-- /* text */$$"
    assert _strip_sql_comments(sql) == sql
    assert _strip_sql_comments("SELECT 1 /* comment */ + 1 -- trailing\n") == "SELECT 1  + 1"


def test_ui_simulations_do_not_mutate_warehouse(app):
    app.action_run({})

    # Check-break rolls back cleanly
    sim_chk = app.action_simulate_check_break({"scenario": "negative_total"})
    assert sim_chk["rolled_back"] is True
    assert sim_chk["failed_count"] >= 2
    assert any(c["name"] == "fct_no_negative_totals" for c in sim_chk["failed_checks"])
    assert app.get_overview()["reconciliation"]["clean"] == 262

    # Ingest-row casting simulation catches bad timestamp
    sim_ing = app.action_simulate_ingest_row(
        {
            "source": "trips",
            "row": {
                "tpep_pickup_datetime": "not-a-time",
                "tpep_dropoff_datetime": "2020-07-01 00:33:39",
                "PULocationID": "238",
                "DOLocationID": "75",
                "fare_amount": "8.0",
                "total_amount": "9.3",
            },
        }
    )
    assert sim_ing["accepted"] is False
    assert sim_ing["reject_reason"] == "tpep_pickup_datetime_not_castable"

    # Retry simulation runs in memory
    sim_ret = app.action_simulate_retry({"fail_times": 2, "retries": 3, "backoff_ms": 0})
    assert sim_ret["ok"] is True
    assert sim_ret["attempts"] == 3
    assert len(sim_ret["events"]) == 3

    sim_fail = app.action_simulate_retry({"fail_times": 3, "retries": 1, "backoff_ms": 0})
    assert sim_fail["ok"] is False
    assert sim_fail["attempts"] == 2
