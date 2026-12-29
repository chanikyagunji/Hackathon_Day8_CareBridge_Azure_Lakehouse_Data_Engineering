# Databricks notebook source
# Shared setup. NOT executed on Databricks: the tested path is src/carebridge (local run).
import json, sys
from delta.tables import DeltaTable
from pyspark.sql import functions as F

repo = "/Workspace/Repos/carebridge"
sys.path.insert(0, f"{repo}/src")
dbutils.widgets.text("batch_id", "")
dbutils.widgets.text("ingest_date", "")
dbutils.widgets.text("account", "stcarebridgedev")
batch_id = dbutils.widgets.get("batch_id")
ingest_date = dbutils.widgets.get("ingest_date")
account = dbutils.widgets.get("account")
spark.conf.set("spark.sql.session.timeZone", "UTC")

sources = json.load(open(f"{repo}/config/sources.json"))["sources"]
entities = json.load(open(f"{repo}/config/entities.json"))
zone = lambda z: f"abfss://{z}@{account}.dfs.core.windows.net"  # access via managed identity, no keys
path = lambda z, name: f"{zone(z)}/{name}"
exists = lambda p: DeltaTable.isDeltaTable(spark, p)
