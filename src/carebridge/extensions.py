"""Advanced extensions A-H (F is in .github/workflows and config/env)."""
import time
from datetime import datetime, timezone

from pyspark.sql import functions as F

from . import drills, gold
from .core import load_json
from .pipeline import run_batch


def onboarding(day2, data, work):
    """A: add the laboratory feed by configuration only."""
    lake = drills.clone(day2, work, "xa")
    cfg = load_json("config/onboarding/lab_results.json")
    lake.sources = lake.sources + [cfg["source"]]
    lake.entities = {**lake.entities, "lab_results": cfg["entity"]}
    state = run_batch(lake, data / "day2", "onboard_lab", "2026-12-29")
    card = next(c for c in state["scorecards"] if c["entity"] == "lab_results")
    assert card["inserted"] == 500, card
    return card


def time_travel_and_cdf(day2):
    """B and C: previous Delta version and Change Data Feed on silver/billing."""
    dt = day2.table("silver/billing")
    v = dt.version()
    bill = next(r for r in day2.read_log("billing_corrections"))["bill_id"]
    at = lambda ver: str(day2.read("silver/billing", ver).filter(F.col("bill_id") == bill).first()["net_amount"])
    feed = day2.table("silver/billing").load_cdf(starting_version=1).read_all()
    types = {}
    for t in feed.column("_change_type").to_pylist():
        types[t] = types.get(t, 0) + 1
    return {"time_travel": {"bill_id": bill, "version": [v - 1, v], "net_amount": [at(v - 1), at(v)],
            "retention_note": "Old versions disappear after VACUUM beyond the retention period (7 days by default)."},
            "change_data_feed": types}


def optimise(day2, work):
    """D: compaction + Z-order on fragmented data, measured by file count and query time."""
    lake = drills.clone(day2, work, "xd")
    df = lake.read("silver/appointments")
    data = lake.to_arrow(df)
    step = data.num_rows // 48 + 1
    for i in range(48):  # many small appends, as frequent micro-batches would produce
        lake.write("demo/fragmented", data.slice(i * step, step))

    def measure():
        start = time.perf_counter()
        n = lake.read("demo/fragmented").filter("clinic_id = 'C01'").count()
        return {"files": len(lake.table("demo/fragmented").file_uris()), "rows_matched": n,
                "seconds": round(time.perf_counter() - start, 3)}

    before = measure()
    lake.table("demo/fragmented").optimize.z_order(["clinic_id", "appointment_datetime"])
    return {"before": before, "after": measure()}


def broadcast_join(lake):
    """Performance decision: broadcast the tiny clinic dimension."""
    spark = lake.read("silver/clinics").sparkSession
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    a, c = lake.read("silver/appointments"), lake.read("silver/clinics").select("clinic_id", "city")
    out = {}
    for label, right in (("shuffle_join", c), ("broadcast_join", F.broadcast(c))):
        df = a.join(right, "clinic_id").groupBy("city").count()
        plan = df._jdf.queryExecution().executedPlan().toString()
        times = []
        for _ in range(3):
            start = time.perf_counter()
            df.collect()
            times.append(time.perf_counter() - start)
        out[label] = {"join_operator": "BroadcastHashJoin" if "BroadcastHashJoin" in plan else "SortMergeJoin",
                      "exchanges_in_plan": plan.count("Exchange "), "median_seconds": round(sorted(times)[1], 3)}
    spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    return out


def lineage(lake):
    """E: one Gold KPI back to its source files."""
    fact = gold.published(lake, "fact_billing").filter("bill_status <> 'CANCELLED'")
    top = fact.groupBy("clinic_id", "month_key").agg(F.sum("net_amount").alias("v")).orderBy("clinic_id", "month_key").first()
    rows = fact.filter((F.col("clinic_id") == top["clinic_id"]) & (F.col("month_key") == top["month_key"]))
    ids = [r["bill_id"] for r in rows.select("bill_id").collect()]
    silver = lake.read("silver/billing").filter(F.col("bill_id").isin(ids))
    bronze = lake.read("bronze/billing").filter(F.col("bill_id").isin(ids))
    files = [{"batch_id": r["_batch_id"], "source_file": r["_source_file"], "sha256": r["_source_checksum"],
              "bills_used": r["count"]} for r in
             bronze.join(silver.select("bill_id", "_batch_id"), ["bill_id", "_batch_id"]).dropDuplicates(["bill_id"])
             .groupBy("_batch_id", "_source_file", "_source_checksum").count().collect()]
    assert sum(f["bills_used"] for f in files) == len(ids)
    return {"kpi": f"net revenue, clinic {top['clinic_id']}, {top['month_key']}", "gold_value": str(top["v"]),
            "gold_rows": len(ids), "silver_sum": str(silver.agg(F.sum("net_amount")).first()[0]), "sources": files}


def alerts(lake, as_of=None):
    """H: freshness alert (simulated Azure Monitor rule)."""
    published = datetime.fromisoformat(lake.state("gold_manifest")["published_at"])
    as_of = as_of or datetime.now(timezone.utc)
    age = (as_of - published).total_seconds() / 3600
    sla = lake.env["freshness_sla_hours"]
    if age > sla:
        lake.alert("stale_data", f"Gold is {age:.0f}h old (SLA {sla}h)")
    return {"age_hours": round(age, 2), "sla_hours": sla, "alert_raised": age > sla}
