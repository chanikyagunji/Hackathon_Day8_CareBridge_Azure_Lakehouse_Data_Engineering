"""Orchestrator (local equivalent of the ADF master pipeline).

Stages: ingest -> silver -> gold. A rerun of the same batch_id skips stages
already completed. Watermarks are committed only after Gold is published.
"""
from . import cdc, gold, ingest, silver
from .core import spark

ORDER = ["clinics", "patients", "appointments", "visits", "billing", "payments"]


def run_batch(lake, src_dir, batch_id, ingest_date, *, fail_stage=None, fail_ingest_times=0,
              gold_fail_after=None):
    state = lake.state(f"batch_{batch_id}")
    if not state:
        seq = lake.state("sequence").get("last", 0) + 1
        lake.save_state("sequence", {"last": seq})
        state = {"batch_id": batch_id, "seq": seq, "done": [], "ingest": {}}
    save = lambda: lake.save_state(f"batch_{batch_id}", state)
    try:
        if "ingest" not in state["done"]:
            for source in lake.sources:
                state["ingest"][source["name"]] = ingest.ingest_source(
                    lake, source, src_dir, batch_id, ingest_date, fail_ingest_times if source["name"] == "billing" else 0)
                save()
            state["done"].append("ingest")
            save()
        if fail_stage == "silver":
            raise RuntimeError("simulated transformation failure")
        if "silver" not in state["done"]:
            prev = {s["entity"]: state["ingest"][s["name"]]["previous_watermark"] for s in lake.sources}
            cards = []
            for entity in ORDER + [e for e in lake.entities if e not in ORDER]:
                cards.append(silver.build(lake, entity, batch_id, state["seq"], prev))
                dim = next((n for n, d in cdc.DIMS.items() if d["entity"] == entity), None)
                if dim:  # dimensions first, so facts see CDC inserts
                    cdc.capture_baseline(lake, dim)
                    if entity == "patients":
                        state["cdc"] = cdc.load_events(lake, src_dir, batch_id)
                        cdc.apply(lake, "clinic")
                    cdc.apply(lake, dim)
            state["scorecards"] = cards
            state["done"].append("silver")
            save()
        if "gold" not in state["done"]:
            gold.evaluate_gate(lake, batch_id, state["scorecards"], state.get("cdc", {}))
            gold.publish(lake, batch_id, fail_after=gold_fail_after)
            state["done"].append("gold")
            save()
    except Exception as e:
        lake.log("pipeline_runs", batch_id=batch_id, source="pipeline", status="FAILED", error=str(e)[:500])
        lake.alert("pipeline_failure", str(e)[:300], batch_id=batch_id)
        # A data-quality or schema failure needs a corrected source: re-read it next time.
        if isinstance(e, (gold.GateFailed, silver.SchemaDrift)):
            state["done"] = []
            save()
        raise
    spark().catalog.clearCache()
    commit_watermarks(lake, state)
    lake.log("pipeline_runs", batch_id=batch_id, source="pipeline", status="SUCCEEDED", error=None)
    return state


def commit_watermarks(lake, state):
    wm = lake.state("watermarks")
    for name, info in state["ingest"].items():
        if info["new_watermark"]:
            wm[name] = info["new_watermark"]
    lake.save_state("watermarks", wm)
