# Databricks notebook source
# MAGIC %run ./00_common

# COMMAND ----------

for s in sources:
    folder = f"{zone('landing')}/source={s['name']}/ingest_date={ingest_date}/batch_id={batch_id}/extract.csv"
    df = (spark.read.option("header", True).csv(folder)
          .withColumn("_batch_id", F.lit(batch_id)).withColumn("_source", F.lit(s["name"]))
          .withColumn("_source_file", F.lit(folder)).withColumn("_ingest_date", F.lit(ingest_date))
          .withColumn("_ingested_at", F.current_timestamp()))
    target = path("bronze", s["name"])
    w = df.write.format("delta").partitionBy("_ingest_date")
    if exists(target):  # replaceWhere makes reruns of a batch idempotent
        w.mode("overwrite").option("replaceWhere", f"_ingest_date = '{ingest_date}' AND _batch_id = '{batch_id}'") \
            .option("mergeSchema", True).save(target)
    else:
        w.save(target)
