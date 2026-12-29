# Databricks notebook source
# MAGIC %run ./00_common

# COMMAND ----------

from types import SimpleNamespace
from carebridge.gold import build_tables

lake = SimpleNamespace(entities=entities,
                       read=lambda name: spark.read.format("delta").load(path(*name.split("/", 1))))
for dim, key in (("patient", "patient_id"), ("clinic", "clinic_id")):
    bad = lake.read(f"silver/dim_{dim}").groupBy(key).agg(F.sum(F.col("current_flag").cast("int")).alias("n")) \
        .filter("n <> 1").count()
    if bad:
        raise ValueError(f"dim_{dim}: {bad} keys without exactly one current row")
# Unlike the local run, tables are overwritten one at a time (no manifest). See docs/architecture.md.
for name, df in build_tables(lake).items():
    df.write.format("delta").mode("overwrite").option("overwriteSchema", True).save(path("gold", name))
