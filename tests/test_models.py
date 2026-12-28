import pathlib

import pytest

from weft import ingest as ingest_mod
from weft import models as models_mod

ROOT = pathlib.Path(__file__).resolve().parent.parent


def test_dependencies_decide_the_order():
    models = models_mod.discover(ROOT / "models")
    order = models_mod.order(models)

    assert order.index("stg_trips") < order.index("trips_quarantine")
    assert order.index("trips_quarantine") < order.index("fct_trips")
    assert order.index("dim_zones") < order.index("fct_trips")
    assert order.index("fct_trips") < order.index("agg_borough_hourly")


def test_a_cycle_is_refused():
    models = {
        "a": models_mod.Model("a", pathlib.Path("a.sql"), ("b",), "select 1"),
        "b": models_mod.Model("b", pathlib.Path("b.sql"), ("a",), "select 1"),
    }
    with pytest.raises(models_mod.ModelError, match="cycle"):
        models_mod.order(models)


def test_a_missing_dependency_is_refused():
    models = {"a": models_mod.Model("a", pathlib.Path("a.sql"), ("nope",), "select 1")}
    with pytest.raises(models_mod.ModelError, match="does not exist"):
        models_mod.order(models)


def test_select_orders_the_selected_model_and_its_dependents():
    models = models_mod.discover(ROOT / "models")
    assert models_mod.order(models, {"stg_trips"}) == [
        "stg_trips", "trips_quarantine", "fct_trips", "agg_borough_hourly"
    ]
    assert models_mod.order(models, {"fct_trips"}) == ["fct_trips", "agg_borough_hourly"]


def test_select_reuses_existing_prerequisites_and_rebuilds_dependents(loaded):
    loaded.execute("ALTER TABLE main.stg_trips ADD COLUMN preserved INTEGER DEFAULT 42")
    ran = models_mod.build(loaded, ROOT / "models", select={"fct_trips"})
    assert ran == ["fct_trips", "agg_borough_hourly"]
    assert loaded.execute("SELECT min(preserved) FROM main.stg_trips").fetchone()[0] == 42


def test_select_staging_reconciles_reloaded_trips_without_touching_dimension(loaded):
    loaded.execute("ALTER TABLE main.dim_zones ADD COLUMN preserved INTEGER DEFAULT 42")
    loaded.execute(
        "INSERT INTO raw.trips SELECT * FROM raw.trips WHERE total_amount >= 0 "
        "AND date_diff('second', tpep_pickup_datetime, tpep_dropoff_datetime) "
        "BETWEEN 1 AND 21600 LIMIT 1"
    )
    ran = models_mod.build(loaded, ROOT / "models", select={"stg_trips"})
    assert ran == ["stg_trips", "trips_quarantine", "fct_trips", "agg_borough_hourly"]
    assert loaded.execute("SELECT count(*) FROM main.stg_trips").fetchone()[0] == 267
    assert loaded.execute("SELECT count(*) FROM main.fct_trips").fetchone()[0] == 263
    assert loaded.execute("SELECT count(*) FROM main.trips_quarantine").fetchone()[0] == 4
    assert loaded.execute("SELECT sum(trips) FROM main.agg_borough_hourly").fetchone()[0] == 263
    assert loaded.execute("SELECT min(preserved) FROM main.dim_zones").fetchone()[0] == 42


def test_select_builds_missing_prerequisites_on_a_fresh_warehouse(con):
    ingest_mod.load_all(con)
    ran = models_mod.build(con, ROOT / "models", select={"fct_trips"})
    assert ran == models_mod.order(models_mod.discover(ROOT / "models"))
    assert con.execute("SELECT sum(trips) FROM main.agg_borough_hourly").fetchone()[0] == 262


def test_select_builds_missing_prerequisites_and_their_dependents(loaded, tmp_path):
    # A missing prerequisite can also feed a sibling not in the original selection.
    (tmp_path / "a.sql").write_text("SELECT 1 AS n")
    (tmp_path / "b.sql").write_text("-- depends: a\nSELECT n FROM main.a")
    (tmp_path / "c.sql").write_text("-- depends: a\nSELECT n FROM main.a")
    loaded.execute("CREATE TABLE main.c AS SELECT 0 AS n")
    ran = models_mod.build(loaded, tmp_path, select={"b"})
    assert ran == ["a", "b", "c"]
    assert loaded.execute("SELECT n FROM main.c").fetchone()[0] == 1


def test_select_combines_overlapping_downstream_paths_once(loaded):
    ran = models_mod.build(loaded, ROOT / "models", select={"dim_zones", "fct_trips"})
    assert ran == ["dim_zones", "fct_trips", "agg_borough_hourly"]


def test_select_refuses_unknown_models_and_missing_dependencies(loaded, tmp_path):
    (tmp_path / "a.sql").write_text("-- depends: missing\nSELECT 1")
    with pytest.raises(models_mod.ModelError, match="does not exist"):
        models_mod.build(loaded, tmp_path, select={"a"})
    with pytest.raises(models_mod.ModelError, match="no such model"):
        models_mod.build(loaded, ROOT / "models", select={"unknown"})


@pytest.mark.parametrize("select", [None, {"stage"}])
def test_failed_build_preserves_previous_tables_and_can_retry(con, tmp_path, select):
    stage = tmp_path / "stage.sql"
    report = tmp_path / "report.sql"
    stage.write_text("SELECT 1 AS id")
    report_sql = "-- depends: stage\nSELECT * FROM stage"
    report.write_text(report_sql)
    models_mod.build(con, tmp_path)

    stage.write_text("SELECT 2 AS id UNION ALL SELECT 3")
    report.write_text("-- depends: stage\nSELECT missing_column FROM stage")
    with pytest.raises(models_mod.ModelError, match=r"report\.sql: .*missing_column"):
        models_mod.build(con, tmp_path, select)

    for table in ("stage", "report"):
        assert con.execute(f"SELECT * FROM {table}").fetchall() == [(1,)]

    report.write_text(report_sql)
    assert models_mod.build(con, tmp_path, select) == ["stage", "report"]
    for table in ("stage", "report"):
        assert con.execute(f"SELECT * FROM {table} ORDER BY id").fetchall() == [(2,), (3,)]


def test_failed_selected_dependent_reuses_existing_prerequisite(con, tmp_path):
    stage = tmp_path / "stage.sql"
    report = tmp_path / "report.sql"
    stage.write_text("SELECT 1 AS id")
    report_sql = "-- depends: stage\nSELECT * FROM stage"
    report.write_text(report_sql)
    models_mod.build(con, tmp_path)

    stage.write_text("SELECT 2 AS id UNION ALL SELECT 3")
    report.write_text("-- depends: stage\nSELECT missing_column FROM stage")
    with pytest.raises(models_mod.ModelError, match=r"report\.sql: .*missing_column"):
        models_mod.build(con, tmp_path, {"report"})

    for table in ("stage", "report"):
        assert con.execute(f"SELECT * FROM {table}").fetchall() == [(1,)]

    report.write_text(report_sql)
    assert models_mod.build(con, tmp_path, {"report"}) == ["report"]
    for table in ("stage", "report"):
        assert con.execute(f"SELECT * FROM {table}").fetchall() == [(1,)]

    assert models_mod.build(con, tmp_path, {"stage"}) == ["stage", "report"]
    for table in ("stage", "report"):
        assert con.execute(f"SELECT * FROM {table} ORDER BY id").fetchall() == [(2,), (3,)]


def test_models_produce_the_expected_grain(loaded):
    staged = loaded.execute("SELECT count(*) FROM main.stg_trips").fetchone()[0]
    clean = loaded.execute("SELECT count(*) FROM main.fct_trips").fetchone()[0]
    quarantined = loaded.execute("SELECT count(*) FROM main.trips_quarantine").fetchone()[0]

    assert staged == 266
    assert clean + quarantined == staged
    assert quarantined == 4
    reasons = dict(
        loaded.execute("SELECT reason, count(*) FROM main.trips_quarantine GROUP BY 1").fetchall()
    )
    assert reasons == {"duration_over_six_hours": 3, "negative_total": 1}
