from datetime import datetime

import pytest

from carebridge import security
from carebridge.cdc import DIMS, build_history
from carebridge.ingest import extract

PATIENT = DIMS["patient"]
BASE = [{"patient_id": "P000001", "full_name": "Synthetic A", "city": "X", "effective_from": "2024-01-01 00:00:00"}]


def event(seq, ts, op="UPDATE", payload='{"city": "Y"}'):
    return {"business_key": "P000001", "source_sequence": seq, "event_timestamp": ts, "operation": op,
            "payload": payload}


def test_scd2_has_one_current_row_and_contiguous_ranges():
    h = build_history(BASE, [event(2, "2026-02-01 00:00:00", payload='{"city": "Z"}'),
                             event(1, "2026-01-01 00:00:00")], PATIENT)
    assert [r["city"] for r in h] == ["X", "Y", "Z"]
    assert [r["current_flag"] for r in h] == [False, False, True]
    assert h[0]["effective_to"] == h[1]["effective_from"] == datetime(2026, 1, 1)


def test_delete_is_a_tombstone_without_pii():
    h = build_history(BASE, [event(1, "2026-01-01 00:00:00", "DELETE", "{}")], PATIENT)
    assert h[-1]["is_deleted"] and h[-1]["current_flag"]
    assert all(r["full_name"] is None for r in h)


def test_window_applies_lookback_and_never_moves_watermark_back(tmp_path):
    f = tmp_path / "s.csv"
    f.write_text("id,updated_at\n1,2026-01-01 00:00:00\n2,2026-01-02 12:00:00\n3,garbage\n")
    source = {"timestamp_format": "yyyy-MM-dd HH:mm:ss", "watermark_column": "updated_at",
              "load_type": "incremental", "lookback_hours": 24}
    _, rows, high = extract(source, f, "2026-01-03 00:00:00")
    assert [r["id"] for r in rows] == ["2", "3"]  # unparseable rows reach the quality rules
    assert high == "2026-01-03 00:00:00"


def test_analyst_cannot_read_silver():
    with pytest.raises(PermissionError):
        security.check_zone("grp-analyst-readonly", "silver")
