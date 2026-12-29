"""End-to-end on a small dataset (about a minute or two)."""
import pytest

from carebridge import serving
from carebridge.core import Lake
from carebridge.generate import generate
from carebridge.pipeline import run_batch


@pytest.fixture(scope="module")
def run(tmp_path_factory):
    root = tmp_path_factory.mktemp("cb")
    data = generate(root / "data", scale=0.05)
    lake = Lake(root / "lake")
    run_batch(lake, data / "day1", "day1", "2026-12-27")
    state = run_batch(lake, data / "day2", "day2", "2026-12-28")
    return lake, data, state


def card(state, entity):
    return next(c for c in state["scorecards"] if c["entity"] == entity)


def test_reconciliation_passes(run):
    assert all(r["passed"] for r in run[0].read_log("reconciliation"))


def test_late_corrections_update_without_double_counting(run):
    lake, _, state = run
    assert card(state, "billing")["updated"] == 25
    ids = [r["bill_id"] for r in lake.rows("silver/billing")]
    assert len(ids) == len(set(ids))


def test_one_current_row_per_dimension_key_after_replay(run):
    lake, data, _ = run
    before = len(lake.rows("silver/dim_patient"))
    run_batch(lake, data / "day2", "replay", "2026-12-28")
    rows = lake.rows("silver/dim_patient")
    current = [r["patient_id"] for r in rows if r["current_flag"]]
    assert len(rows) == before
    assert len(current) == len(set(current)) == len({r["patient_id"] for r in rows})


def test_deleted_patient_pii_removed_from_silver(run):
    row = next(r for r in run[0].rows("silver/patients") if r["patient_id"] == "P000002")
    assert row["full_name"] is None and row["date_of_birth"] is None


def test_serving_has_no_sensitive_columns_and_all_queries_run(run, tmp_path):
    db = serving.load(run[0])
    counts = serving.run_queries(db, tmp_path)
    assert len(counts) == 7 and all(counts[q] for q in ("q1_daily_appointments", "q3_monthly_revenue", "q6_clinic_scorecard"))
    header = (tmp_path / "q5_visit_frequency.csv").read_text().splitlines()[0]
    assert "patient_key" in header and "full_name" not in header
