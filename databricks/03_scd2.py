# Databricks notebook source
# MAGIC %run ./00_common

# COMMAND ----------

from carebridge.cdc import DIMS, build_history

events_path = path("bronze", "cdc_log")
raw = f"{zone('source-drop')}/cdc/{ingest_date}.json"  # partner drop, read directly
try:
    incoming = spark.createDataFrame(
        [(e["entity"], e["business_key"], e["operation"], e["source_sequence"], e["event_timestamp"],
          json.dumps(e.get("payload", {}))) for e in json.loads(dbutils.fs.head(raw, 10_000_000))],
        "entity string, business_key string, operation string, source_sequence long, event_timestamp string, payload string")
except Exception as err:
    if "FileNotFoundException" not in str(err):
        raise
    incoming = None
if incoming is not None:
    incoming = incoming.dropDuplicates(["entity", "business_key", "source_sequence"])
    if exists(events_path):
        (DeltaTable.forPath(spark, events_path).alias("t").merge(incoming.alias("s"),
            "t.entity=s.entity AND t.business_key=s.business_key AND t.source_sequence=s.source_sequence")
         .whenNotMatchedInsertAll().execute())
    else:
        incoming.write.format("delta").save(events_path)

events = [r.asDict() for r in spark.read.format("delta").load(events_path).collect()] if exists(events_path) else []
for name, dim in DIMS.items():
    key = dim["key"]
    base_path, target = path("silver", f"{name}_baseline"), path("silver", f"dim_{name}")
    mine = [e for e in events if e["entity"] == name]
    snap = spark.read.format("delta").load(path("silver", dim["entity"]))
    since = F.col("registration_date").cast("string") if "registration_date" in snap.columns else F.lit("2020-01-01")
    snap = snap.select(key, F.concat(since, F.lit(" 00:00:00")).alias("effective_from"),
                       *[F.col(a).cast("string").alias(a) for a in dim["attrs"]])
    if mine:
        snap = snap.filter(~F.col(key).isin([e["business_key"] for e in mine]))
    if exists(base_path):
        DeltaTable.forPath(spark, base_path).alias("t").merge(snap.alias("s"), f"t.{key}=s.{key}") \
            .whenNotMatchedInsertAll().execute()
    else:
        snap.write.format("delta").save(base_path)
    baseline = [r.asDict() for r in spark.read.format("delta").load(base_path).collect()]
    schema = ", ".join([f"{key} string", *[f"{a} string" for a in dim["attrs"]], "source_sequence long",
                        "operation string", "is_deleted boolean", "effective_from timestamp",
                        "effective_to timestamp", "current_flag boolean"])
    cols = [c.split()[0] for c in schema.split(", ")]
    history = spark.createDataFrame([[h[c] for c in cols] for h in build_history(baseline, mine, dim)], schema)
    if exists(target):
        (DeltaTable.forPath(spark, target).alias("t")
         .merge(history.alias("s"), f"t.{key}=s.{key} AND t.source_sequence=s.source_sequence")
         .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    else:
        history.write.format("delta").save(target)
