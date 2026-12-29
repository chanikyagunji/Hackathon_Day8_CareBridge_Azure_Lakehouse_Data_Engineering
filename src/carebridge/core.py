"""Spark session, Delta storage adapter, configuration and control metadata.

Spark does the transformations. Delta tables are written with delta-rs (the
`deltalake` package) so the project runs without downloading Spark JARs.
On Databricks, use the native Delta notebooks in /databricks instead.
"""
import json, os, shutil, uuid
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[2]
_spark = None


def spark():
    global _spark
    if _spark is None:
        _spark = (SparkSession.builder.master("local[4]").appName("carebridge")
                  .config("spark.driver.memory", os.environ.get("CAREBRIDGE_DRIVER_MEMORY", "3g"))
                  .config("spark.sql.shuffle.partitions", "4")
                  .config("spark.sql.session.timeZone", "UTC")
                  .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
                  .config("spark.ui.enabled", "false")
                  .getOrCreate())
        _spark.sparkContext.setLogLevel("ERROR")
    return _spark


def load_json(rel):
    return json.loads((ROOT / rel).read_text())


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class Lake:
    """ADLS Gen2 stand-in: one folder per zone (landing, bronze, silver, gold, ...)."""

    def __init__(self, root, env="dev"):
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.env = load_json(f"config/env/{env}.json")
        self.sources = load_json("config/sources.json")["sources"]
        self.entities = load_json("config/entities.json")

    # ---- Delta tables -------------------------------------------------
    def path(self, name):
        return self.root / name

    def exists(self, name):
        return (self.path(name) / "_delta_log").exists()

    def table(self, name, version=None):
        from deltalake import DeltaTable  # lazy: Databricks uses native Delta
        return DeltaTable(str(self.path(name)), version=version)

    def to_arrow(self, df):
        tmp = self.root / "_tmp" / uuid.uuid4().hex
        df.write.parquet(str(tmp))
        out = pq.read_table(str(tmp))
        shutil.rmtree(tmp)
        return out

    def read(self, name, version=None):
        """Delta table (optionally an older version) as a Spark DataFrame."""
        dt = self.table(name, version)
        files = dt.file_uris()
        if files:
            return (spark().read.option("mergeSchema", "true")
                    .option("basePath", str(self.path(name))).parquet(*files))
        tmp = self.root / "_tmp" / f"{uuid.uuid4().hex}.parquet"
        tmp.parent.mkdir(exist_ok=True)
        pq.write_table(pa.schema(dt.schema()).empty_table(), tmp)
        return spark().read.parquet(str(tmp))

    def write(self, name, df, mode="append", **kw):
        data = df if isinstance(df, pa.Table) else self.to_arrow(df)
        if not self.exists(name):
            kw.setdefault("configuration", {"delta.enableChangeDataFeed": "true"})
        from deltalake import write_deltalake
        write_deltalake(str(self.path(name)), data, mode=mode, **kw)

    def replace_batch(self, name, df, batch_id, partition_by=None):
        """Idempotent append: rows of the same batch are removed first."""
        if self.exists(name):
            self.table(name).delete(f"_batch_id = '{batch_id}'")
            self.write(name, df, schema_mode="merge")
        else:
            self.write(name, df, partition_by=partition_by)

    def rows(self, name, version=None):
        if not self.exists(name):
            return []
        return self.table(name, version).to_pyarrow_table().to_pylist()

    # ---- control metadata (Azure SQL control tables in the cloud design) --
    def state(self, name, default=None):
        p = self.root / "_control" / f"{name}.json"
        return json.loads(p.read_text()) if p.exists() else (default if default is not None else {})

    def save_state(self, name, value):
        p = self.root / "_control" / f"{name}.json"
        p.parent.mkdir(exist_ok=True)
        tmp = p.with_suffix(".tmp")
        tmp.write_text(json.dumps(value, indent=2, default=str))
        os.replace(tmp, p)  # atomic

    def log(self, stream, **record):
        p = self.root / "_control" / f"{stream}.jsonl"
        p.parent.mkdir(exist_ok=True)
        with p.open("a") as f:
            f.write(json.dumps({"logged_at": now(), **record}, default=str) + "\n")

    def read_log(self, stream):
        p = self.root / "_control" / f"{stream}.jsonl"
        return [json.loads(x) for x in p.read_text().splitlines()] if p.exists() else []

    def alert(self, kind, message, **extra):
        """Simulated Azure Monitor alert."""
        self.log("alerts", kind=kind, message=message, **extra)
