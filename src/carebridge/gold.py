"""Quality gate and atomic Gold publication.

All Gold tables are written first; consumers only see them once
`gold_manifest.json` (table -> Delta version) is replaced, which is atomic.
"""
import os

from pyspark.sql import functions as F

from .core import now

TZ = "Asia/Kolkata"


class GateFailed(Exception):
    pass


def evaluate_gate(lake, batch_id, scorecards, cdc_stats):
    failures = []
    latest = {}
    for r in lake.read_log("reconciliation"):
        if r["batch_id"] == batch_id:
            latest[(r["entity"], r["check"])] = r
    failures += [f"reconciliation {e}.{c}: {r['source_value']} != {r['target_value']}"
                 for (e, c), r in latest.items() if not r["passed"]]
    for card in scorecards:
        rate = card["rejected"] / card["total"] if card["total"] else 0
        if card["total"] >= 20 and rate > lake.env["max_reject_rate"]:
            failures.append(f"{card['entity']}: reject rate {rate:.1%} above {lake.env['max_reject_rate']:.0%}")
    for dim, key in (("patient", "patient_id"), ("clinic", "clinic_id")):
        d = lake.read(f"silver/dim_{dim}")
        bad = d.groupBy(key).agg(F.sum(F.col("current_flag").cast("int")).alias("n")).filter("n <> 1").count()
        if bad:
            failures.append(f"dim_{dim}: {bad} keys without exactly one current row")
    if cdc_stats.get("rejected"):
        failures.append(f"cdc: {cdc_stats['rejected']} malformed events")
    lake.log("gates", batch_id=batch_id, passed=not failures, failures=failures)
    if failures:
        lake.alert("quality_gate", "Gold publication blocked", batch_id=batch_id, failures=failures)
        raise GateFailed("; ".join(failures))


def _pseudonym(col):
    salt = os.environ.get("CAREBRIDGE_SALT", "dev-only-salt")  # Key Vault secret in Azure
    return F.substring(F.sha2(F.concat(F.lit(salt), col), 256), 1, 16)


def _lineage(df):
    return [F.col("_batch_id").alias("batch_id"), F.col("_source_file").alias("source_file")]


def build_tables(lake):
    s = {e: lake.read(f"silver/{e}") for e in lake.entities}
    local = lambda c: F.from_utc_timestamp(c, TZ)
    day = lambda c: F.date_format(local(c), "yyyy-MM-dd")
    a, v, b, p = s["appointments"], s["visits"], s["billing"], s["payments"]
    t = {}
    t["fact_appointment"] = a.select(
        "appointment_id", _pseudonym(F.col("patient_id")).alias("patient_key"), "clinic_id",
        day("appointment_datetime").alias("business_date"),
        F.date_format(local("appointment_datetime"), "yyyy-MM").alias("month_key"),
        "appointment_status", "booking_channel", *_lineage(a))
    t["fact_visit"] = v.select(
        "visit_id", "appointment_id", _pseudonym(F.col("patient_id")).alias("patient_key"), "clinic_id",
        day("visit_datetime").alias("business_date"), "visit_type", "visit_status", *_lineage(v))
    bill = b.join(v.select("visit_id", "clinic_id"), "visit_id")
    t["fact_billing"] = bill.select(
        "bill_id", "visit_id", "clinic_id", F.date_format("bill_date", "yyyy-MM-dd").alias("business_date"),
        F.date_format("bill_date", "yyyy-MM").alias("month_key"), "gross_amount", "discount_amount",
        "net_amount", "bill_status", *_lineage(b))
    t["fact_payment"] = p.select("payment_id", "bill_id", day("payment_datetime").alias("business_date"),
                                 "payment_amount", "payment_status", *_lineage(p))
    paid = p.groupBy("bill_id").agg(
        F.sum(F.when(F.col("payment_status") == "SUCCESS", F.col("payment_amount"))
              .when(F.col("payment_status") == "REFUNDED", -F.col("payment_amount"))
              .otherwise(0)).alias("paid_amount"))
    due = F.when(F.col("bill_status") == "CANCELLED", F.lit(0)).otherwise(F.col("net_amount")).cast("decimal(12,2)")
    rec = (t["fact_billing"].join(paid, "bill_id", "left")
           .withColumn("paid_amount", F.coalesce("paid_amount", F.lit(0)).cast("decimal(12,2)"))
           .withColumn("due_amount", due)
           .withColumn("balance", (F.col("due_amount") - F.col("paid_amount")).cast("decimal(12,2)")))
    t["bill_reconciliation"] = rec.select(
        "bill_id", "clinic_id", "month_key", "due_amount", "paid_amount", "balance",
        F.when(F.col("balance") < 0, "OVERPAID").when(F.col("balance") == 0, "PAID")
        .when(F.col("paid_amount") <= 0, "UNPAID").otherwise("PARTIALLY_PAID").alias("payment_state"))
    ts = lambda c: F.date_format(c, "yyyy-MM-dd HH:mm:ss")
    pat = lake.read("silver/dim_patient")
    age = F.floor(F.months_between(F.current_date(), F.to_date("date_of_birth")) / 120) * 10
    t["dim_patient_history"] = pat.select(  # no name, no date of birth
        _pseudonym(F.col("patient_id")).alias("patient_key"), "city",
        F.concat(age.cast("int").cast("string"), F.lit("s")).alias("age_band"), "is_deleted",
        ts("effective_from").alias("effective_from"), ts("effective_to").alias("effective_to"), "current_flag")
    t["dim_clinic_history"] = lake.read("silver/dim_clinic").select(
        "clinic_id", "clinic_name", "city", "region", "active_flag", "is_deleted",
        ts("effective_from").alias("effective_from"), ts("effective_to").alias("effective_to"), "current_flag")
    return t


def publish(lake, batch_id, fail_after=None):
    manifest = {"batch_id": batch_id, "published_at": now(), "tables": {}}
    for i, (name, df) in enumerate(build_tables(lake).items()):
        if fail_after is not None and i == fail_after:
            raise RuntimeError("simulated failure during Gold publication")
        lake.write(f"gold/{name}", df, mode="overwrite", schema_mode="overwrite")
        manifest["tables"][name] = lake.table(f"gold/{name}").version()
    lake.save_state("gold_manifest", manifest)
    return manifest


def published(lake, name):
    """Read the published (not merely latest) version of a Gold table."""
    return lake.read(f"gold/{name}", version=lake.state("gold_manifest")["tables"][name])
