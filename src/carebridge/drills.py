"""Failure-injection drills. Each runs on a private copy of a real lake and records evidence.

Every drill asserts its expected outcome; a failed assertion stops the run.
"""
import csv, json, shutil
from pathlib import Path

from . import gold, ingest, silver
from .core import Lake
from .pipeline import commit_watermarks, run_batch


def clone(base, work, name):
    target = work / name
    shutil.rmtree(target, ignore_errors=True)
    shutil.copytree(base.root, target)
    return Lake(target)


def copy_src(src, dest):
    shutil.rmtree(dest, ignore_errors=True)
    shutil.copytree(src, dest)
    return dest


def edit_csv(path, fn):
    with path.open(newline="") as f:
        rows = [fn(dict(r)) for r in csv.DictReader(f)]
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def keys(lake, entity):
    k = lake.entities[entity]["key"]
    return sorted(r[k] for r in lake.rows(f"silver/{entity}"))


def net_total(lake):
    return float(sum(r["net_amount"] for r in lake.rows("silver/billing") if r["bill_status"] != "CANCELLED"))


def dim_snapshot(lake, name):
    return sorted(json.dumps(r, sort_keys=True, default=str) for r in lake.rows(f"silver/dim_{name}"))


def raises(exc, fn):
    try:
        fn()
    except exc as e:
        return str(e)[:300]
    raise AssertionError(f"expected {exc.__name__}")


def watermark_failure(day1, day2, data, work):
    lake = clone(day1, work, "d1")
    for s in lake.sources:
        s["lookback_hours"] = 0  # disabled for the drill so the loss is visible
    good = lake.state("watermarks")
    error = raises(RuntimeError, lambda: run_batch(lake, data / "day2", "bad", "2026-12-28", fail_stage="silver"))
    assert lake.state("watermarks") == good, "a correct pipeline does not advance on failure"
    commit_watermarks(lake, lake.state("batch_bad"))  # injected bug: commit despite failure
    advanced = lake.state("watermarks")

    def pending():
        out = {}
        for s in lake.sources:
            if s["load_type"] == "incremental":
                out[s["name"]] = len(ingest.extract(s, data / "day2" / s["path"], lake.state("watermarks").get(s["name"]))[1])
        return out

    skipped_view = pending()
    lake.save_state("watermarks", good)  # recovery: restore last successfully committed values
    recovered_view = pending()
    run_batch(lake, data / "day2", "recovery", "2026-12-28")
    for entity in ("appointments", "visits", "billing", "payments"):
        assert keys(lake, entity) == keys(day2, entity), entity
    assert net_total(lake) == net_total(day2)
    return {"injected": error, "last_good_watermarks": good, "wrongly_advanced_watermarks": advanced,
            "rows_next_run_would_extract_when_broken": skipped_view,
            "rows_extracted_after_reset": recovered_view, "keys_match_clean_run": True, "net_revenue_matches": True}


def duplicate_cdc(day1, day2, data, work):
    lake = clone(day2, work, "d2")
    before = {n: dim_snapshot(lake, n) for n in ("patient", "clinic")}
    stats = [run_batch(lake, data / "day2", f"replay{i}", "2026-12-28")["cdc"] for i in (1, 2)]
    assert all(s["new"] == 0 and s["duplicate"] == s["received"] for s in stats)
    assert before == {n: dim_snapshot(lake, n) for n in before}
    assert net_total(lake) == net_total(day2)
    return {"replay_stats": stats, "dimension_history_unchanged": True, "net_revenue_unchanged": True}


def out_of_order(day1, day2, data, work):
    lake = clone(day2, work, "d3")
    src = copy_src(data / "day2", work / "d3_src")
    (src / "cdc_changes.json").write_text(json.dumps([{
        "entity": "patient", "business_key": "P000001", "operation": "UPDATE", "source_sequence": 100,
        "event_timestamp": "2026-12-28 07:00:00", "payload": {"city": "Nellore"}}]))
    with (src / "billing.csv").open(newline="") as f:
        corrected = next(r for r in csv.DictReader(f) if r["bill_status"] == "CORRECTED")
    with (src / "billing.csv").open("a", newline="") as f:  # older version of an already corrected bill
        stale = dict(corrected, discount_amount="0.00", net_amount=corrected["gross_amount"], bill_status="ISSUED",
                     updated_at=corrected["updated_at"].replace(" 21:", " 20:"))
        assert stale["updated_at"] < corrected["updated_at"]
        csv.DictWriter(f, fieldnames=list(stale)).writerow(stale)
    # Drop the newer copies so only the stale one arrives for this bill.
    lines = (src / "billing.csv").read_text().splitlines(keepends=True)
    (src / "billing.csv").write_text("".join(
        x for x in lines if not (x.startswith(corrected["bill_id"] + ",") and ",CORRECTED," in x)))
    state = run_batch(lake, src, "late", "2026-12-29")
    history = sorted((r for r in lake.rows("silver/dim_patient") if r["patient_id"] == "P000001"),
                     key=lambda r: r["source_sequence"])
    current = [r for r in history if r["current_flag"]]
    assert len(current) == 1 and current[0]["city"] == "Kadapa"
    assert net_total(lake) == net_total(day2)
    card = next(c for c in state["scorecards"] if c["entity"] == "billing")
    assert card["stale"] == 1, card
    return {"cdc": state["cdc"], "history": [{k: str(r[k]) for k in ("source_sequence", "city", "effective_from",
            "effective_to", "current_flag")} for r in history], "stale_billing_rows_ignored": card["stale"],
            "current_city": "Kadapa", "net_revenue_unchanged": True}


def schema_drift(day1, day2, data, work):
    lake = clone(day1, work, "d4")
    src = copy_src(data / "day2", work / "d4_src")
    published = lake.state("gold_manifest")

    def rename(r):
        r["status"] = r.pop("appointment_status")
        return r

    edit_csv(src / "appointments.csv", rename)
    renamed = raises(silver.SchemaDrift, lambda: run_batch(lake, src, "day2", "2026-12-28"))
    assert lake.state("gold_manifest") == published
    next(s for s in lake.sources if s["name"] == "appointments")["column_map"] = {"status": "appointment_status"}
    # Type change: amounts arrive as text such as "INR 500.00".
    edit_csv(src / "billing.csv", lambda r: dict(r, gross_amount="INR " + r["gross_amount"]))
    typed = raises(gold.GateFailed, lambda: run_batch(lake, src, "day2", "2026-12-28"))
    assert lake.state("gold_manifest") == published, "Gold must stay on the last good version"
    reasons = sorted({r["reasons"] for r in lake.rows("quarantine/records") if r["entity"] == "billing" and r["batch_id"] == "day2"})
    shutil.copy(data / "day2" / "billing.csv", src / "billing.csv")  # source fixed
    run_batch(lake, src, "day2", "2026-12-28")  # same batch id
    for entity in ("appointments", "visits", "billing", "payments"):
        assert keys(lake, entity) == keys(day2, entity), entity
    assert net_total(lake) == net_total(day2)
    wrong = lake.read("silver/billing").selectExpr("bill_id", "'abc' AS net_amount").limit(1)
    enforced = raises(Exception, lambda: lake.write("silver/billing", wrong, mode="append"))
    return {"renamed_column": renamed, "compatibility_fix": "column_map status -> appointment_status",
            "type_change_gate": typed, "quarantine_reasons": reasons, "gold_unchanged_while_blocked": True,
            "corrected_rerun_matches_clean_run": True, "delta_schema_enforcement_error": enforced}


def partial_failure(day1, day2, data, work):
    lake = clone(day1, work, "d5")
    published, wm = lake.state("gold_manifest"), lake.state("watermarks")
    error = raises(RuntimeError, lambda: run_batch(lake, data / "day2", "day2", "2026-12-28", gold_fail_after=3))
    assert lake.state("gold_manifest") == published and lake.state("watermarks") == wm
    done_before = lake.state("batch_day2")["done"]
    versions = {e: lake.table(f"silver/{e}").version() for e in lake.entities}
    run_batch(lake, data / "day2", "day2", "2026-12-28")
    assert versions == {e: lake.table(f"silver/{e}").version() for e in lake.entities}, "Silver was not rewritten"
    assert lake.state("gold_manifest")["batch_id"] == "day2"
    return {"injected": error, "completed_stages_at_failure": done_before, "consumers_saw_old_gold": True,
            "watermarks_held": True, "restart_ran_only": "gold", "silver_versions_unchanged": True}


def financial_mismatch(day1, day2, data, work):
    changes = [r for r in day2.read_log("billing_corrections") if r["batch_id"] == "day2"]
    ids = {c["bill_id"] for c in changes}

    def states(lake):
        return {r["bill_id"]: r for r in gold.published(lake, "bill_reconciliation").collect() if r["bill_id"] in ids}

    before, after = states(day1), states(day2)
    impact = sum(float(c["new_net"]) - float(c["old_net"]) for c in changes)
    old_ids = set(keys(day1, "billing"))
    new_bills = sum(float(r["net_amount"]) for r in day2.rows("silver/billing") if r["bill_id"] not in old_ids)
    assert abs((net_total(day2) - net_total(day1)) - (impact + new_bills)) < 0.01
    assert len(keys(day2, "billing")) == len(set(keys(day2, "billing")))
    return {"bills_corrected": len(ids), "revenue_impact_of_corrections": impact, "revenue_from_new_bills": new_bills,
            "total_change_in_net_revenue": net_total(day2) - net_total(day1), "bridge_balances": True,
            "examples": [{"bill_id": b, "paid": float(after[b]["paid_amount"]),
                          "before": [float(before[b]["due_amount"]), before[b]["payment_state"]],
                          "after": [float(after[b]["due_amount"]), after[b]["payment_state"]]}
                         for b in sorted(ids)[:5]]}


def transient_retry(day1, day2, data, work):
    lake = clone(day1, work, "d7")
    run_batch(lake, data / "day2", "day2", "2026-12-28", fail_ingest_times=2)
    attempts = [e for e in lake.read_log("errors")]
    fail = clone(day1, work, "d7b")
    error = raises(ingest.TransientError, lambda: run_batch(fail, data / "day2", "day2", "2026-12-28", fail_ingest_times=9))
    return {"recovered_after_attempts": [a["attempt"] for a in attempts], "max_attempts": lake.env["max_retries"] + 1,
            "exhausted_retries_error": error, "alerts": [a["message"][:120] for a in fail.read_log("alerts")]}


DRILLS = {"1_watermark_failure": watermark_failure, "2_duplicate_cdc": duplicate_cdc,
          "3_out_of_order": out_of_order, "4_schema_drift": schema_drift, "5_partial_failure": partial_failure,
          "6_financial_mismatch": financial_mismatch, "7_transient_retry": transient_retry}


def run_all(day1, day2, data, work, out_dir: Path):
    out_dir.mkdir(parents=True, exist_ok=True)
    for name, drill in DRILLS.items():
        evidence = {"drill": name, "result": "PASS", **drill(day1, day2, data, work)}
        (out_dir / f"{name}.json").write_text(json.dumps(evidence, indent=2, default=str) + "\n")
        print("drill passed:", name, flush=True)
