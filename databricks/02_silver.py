# Databricks notebook source
# MAGIC %run ./00_common

# COMMAND ----------

from carebridge.silver import check_refs, check_schema, dedupe, prepare

order = ["clinics", "patients", "appointments", "visits", "billing", "payments"]
breaches = []
for entity in order:
    spec, key = entities[entity], entities[entity]["key"]
    parts = []
    for s in [s for s in sources if s["entity"] == entity]:
        rows = spark.read.format("delta").load(path("bronze", s["name"])).filter(F.col("_batch_id") == batch_id)
        missing, _ = check_schema(rows.columns, s, spec)
        if missing:
            raise ValueError(f"schema drift in {s['name']}: missing {missing}")
        parts.append(prepare(rows, s, spec))
    df = parts[0]
    for p in parts[1:]:
        df = df.unionByName(p)
    parents = {e: spark.read.format("delta").load(path("silver", e)) for e in spec["refs"].values()}
    df = check_refs(df, spec, parents)
    total, bad = df.count(), df.filter(F.size("_errors") > 0)
    rejected = bad.count()
    (bad.select(F.col("_batch_id").alias("batch_id"), F.lit(entity).alias("entity"), "_source_file",
                F.col(key).alias("record_key"), F.concat_ws(",", "_errors").alias("reasons"), "_payload")
     .write.format("delta").mode("overwrite")
     .option("replaceWhere", f"batch_id = '{batch_id}' AND entity = '{entity}'")
     .partitionBy("entity").save(path("quarantine", "records")))
    if total >= 20 and rejected / total > 0.05:  # raised after valid rows are saved
        breaches.append(f"{entity}: reject rate {rejected / total:.1%} above 5%")
    latest = dedupe(df.filter(F.size("_errors") == 0), spec).drop("_errors", "_payload") \
        .withColumn("_warnings", F.concat_ws(",", "_warnings"))
    target = path("silver", entity)
    if not exists(target):
        latest.write.format("delta").option("delta.enableChangeDataFeed", "true").save(target)
        continue
    newer = f"s.{spec['order_by']} >= t.{spec['order_by']} AND " if spec["order_by"] else ""
    (DeltaTable.forPath(spark, target).alias("t").merge(latest.alias("s"), f"t.{key} = s.{key}")
     .whenMatchedUpdateAll(condition=f"{newer}s._row_hash <> t._row_hash")
     .whenNotMatchedInsertAll().execute())

# Valid rows stay in Silver; failing here stops the ADF chain before Gold.
if breaches:
    raise ValueError("; ".join(breaches))
