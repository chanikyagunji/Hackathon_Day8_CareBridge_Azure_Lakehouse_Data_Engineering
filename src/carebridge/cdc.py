"""CDC and SCD Type 2 for patient and clinic.

History is rebuilt deterministically from a de-duplicated change log: baseline
snapshot (sequence 0) + CDC events ordered by source_sequence. Replays are
no-ops, and a late older event slots into history without touching the current
version. DELETE is a soft delete (tombstone) with PII removed.
"""
import json
from datetime import datetime
from pathlib import Path

import pyarrow as pa

DIMS = {
    "patient": {"entity": "patients", "key": "patient_id", "pii": ["full_name", "date_of_birth"],
                "attrs": ["full_name", "date_of_birth", "city", "registration_date"]},
    "clinic": {"entity": "clinics", "key": "clinic_id", "pii": [],
               "attrs": ["clinic_name", "city", "region", "active_flag"]},
}
OPEN_END = None


def _ts(s):
    return datetime.strptime(s, "%Y-%m-%d %H:%M:%S")


def build_history(baseline, events, dim):
    """Pure function: baseline rows + unique events -> SCD2 rows."""
    key, attrs = dim["key"], dim["attrs"]
    by_key = {}
    for b in baseline:
        by_key.setdefault(b[key], []).append((0, "INSERT", _ts(b["effective_from"]), {a: b.get(a) for a in attrs}))
    for e in events:
        by_key.setdefault(e["business_key"], []).append(
            (e["source_sequence"], e["operation"], _ts(e["event_timestamp"]), json.loads(e["payload"])))
    out = []
    for k, changes in sorted(by_key.items()):
        state, versions, clock = {a: None for a in attrs}, [], None
        for seq, op, ts, payload in sorted(changes, key=lambda c: c[0]):
            if op != "DELETE":
                state = {**state, **{a: str(v) for a, v in payload.items() if a in attrs and v is not None}}
            clock = max(clock or ts, ts)  # effective_from never goes backwards
            versions.append({key: k, **state, "source_sequence": seq, "operation": op,
                             "is_deleted": op == "DELETE", "effective_from": clock})
        deleted = versions[-1]["is_deleted"]
        for i, v in enumerate(versions):
            nxt = versions[i + 1]["effective_from"] if i + 1 < len(versions) else OPEN_END
            v.update(effective_to=nxt, current_flag=nxt is None and i == len(versions) - 1)
            if deleted:
                v.update({a: None for a in dim["pii"]})
        out += versions
    return out


def _schema(dim):
    s = pa.string()
    return pa.schema([(dim["key"], s), *[(a, s) for a in dim["attrs"]], ("source_sequence", pa.int64()),
                      ("operation", s), ("is_deleted", pa.bool_()), ("effective_from", pa.timestamp("us")),
                      ("effective_to", pa.timestamp("us")), ("current_flag", pa.bool_())])


def capture_baseline(lake, name):
    """First snapshot seen per key; insert-only."""
    dim = DIMS[name]
    table, key = f"silver/{name}_baseline", dim["key"]
    known = {r[key] for r in lake.rows(table)}
    # Keys that exist only because of a CDC INSERT already have their history.
    known |= {r["business_key"] for r in lake.rows("bronze/cdc_log") if r["entity"] == name}
    rows = []
    for r in lake.rows(f"silver/{dim['entity']}"):
        if r[key] in known:
            continue
        since = r.get("registration_date")
        rows.append({key: r[key], "effective_from": f"{since or '2020-01-01'} 00:00:00",
                     **{a: None if r.get(a) is None else str(r[a]) for a in dim["attrs"]}})
    if rows:
        schema = pa.schema([(c, pa.string()) for c in [key, "effective_from", *dim["attrs"]]])
        lake.write(table, pa.Table.from_pylist(rows, schema=schema))


def load_events(lake, src_dir, batch_id):
    """Append new events to the CDC log; (entity, key, sequence) is unique."""
    path = Path(src_dir) / "cdc_changes.json"
    events = json.loads(path.read_text()) if path.exists() else []
    seen = {(r["entity"], r["business_key"], r["source_sequence"]) for r in lake.rows("bronze/cdc_log")}
    new, stats = [], {"received": len(events), "new": 0, "duplicate": 0, "out_of_order": 0, "rejected": 0}
    high = {}
    for r in lake.rows("bronze/cdc_log"):
        k = (r["entity"], r["business_key"])
        high[k] = max(high.get(k, 0), r["source_sequence"])
    for e in events:
        valid = (e.get("entity") in DIMS and e.get("business_key") and
                 e.get("operation") in ("INSERT", "UPDATE", "DELETE") and isinstance(e.get("source_sequence"), int))
        if not valid:
            stats["rejected"] += 1
            lake.log("cdc_rejects", batch_id=batch_id, event=e)
            continue
        ident = (e["entity"], e["business_key"], e["source_sequence"])
        if ident in seen:
            stats["duplicate"] += 1
            continue
        seen.add(ident)
        if e["source_sequence"] < high.get(ident[:2], 0):
            stats["out_of_order"] += 1
        high[ident[:2]] = max(high.get(ident[:2], 0), e["source_sequence"])
        new.append({**e, "payload": json.dumps(e.get("payload", {})), "_batch_id": batch_id})
    stats["new"] = len(new)
    if new:
        lake.write("bronze/cdc_log", pa.Table.from_pylist(new))
    return stats


def apply(lake, name):
    """Rebuild dim history, MERGE it, and sync current rows into Silver."""
    dim = DIMS[name]
    key, target = dim["key"], f"silver/dim_{name}"
    events = [r for r in lake.rows("bronze/cdc_log") if r["entity"] == name]
    history = build_history(lake.rows(f"silver/{name}_baseline"), events, dim)
    data = pa.Table.from_pylist(history, schema=_schema(dim))
    if not lake.exists(target):
        lake.write(target, data)
    else:
        changed = " OR ".join(f"(t.{c} IS DISTINCT FROM s.{c})" for c in
                              [*dim["attrs"], "operation", "is_deleted", "effective_from", "effective_to", "current_flag"])
        (lake.table(target).merge(data, f"t.{key} = s.{key} AND t.source_sequence = s.source_sequence",
                                  source_alias="s", target_alias="t")
         .when_matched_update_all(predicate=changed).when_not_matched_insert_all().execute())
    _sync_silver(lake, dim, [h for h in history if h["current_flag"]], {e["business_key"] for e in events})


def _sync_silver(lake, dim, current, touched):
    """CDC inserts/updates/deletes are reflected in the Silver entity table."""
    if not touched:
        return
    from pyspark.sql import functions as F
    target, key = f"silver/{dim['entity']}", dim["key"]
    schema = lake.read(target).schema
    existing = {r[key]: r for r in lake.rows(target)}
    rows = []
    for c in current:
        if c[key] not in touched:
            continue
        row = dict(existing.get(c[key]) or {f.name: None for f in schema})
        for a in dim["attrs"]:
            v = c[a]
            if v is None and c["is_deleted"] and a in dim["pii"]:
                row[a] = None
                continue
            if v is not None and schema[a].dataType.simpleString() == "date":
                v = datetime.strptime(v, "%Y-%m-%d").date()
            if v is not None:
                row[a] = v
        row[key] = c[key]
        row["_batch_seq"] = row["_batch_seq"] or 0
        row["_batch_id"] = row["_batch_id"] or "cdc"
        row["_row_hash"] = row["_row_hash"] or f"cdc-{c[key]}"
        row["_source"] = row["_source"] or "cdc"
        row["_source_file"] = row["_source_file"] or "cdc_changes.json"
        row["_warnings"] = row["_warnings"] or ""
        rows.append(row)
    data = pa.Table.from_pylist(rows, schema=lake.table(target).to_pyarrow_table().schema)
    (lake.table(target).merge(data, f"t.{key} = s.{key}", source_alias="s", target_alias="t")
     .when_matched_update_all().when_not_matched_insert_all().execute())
