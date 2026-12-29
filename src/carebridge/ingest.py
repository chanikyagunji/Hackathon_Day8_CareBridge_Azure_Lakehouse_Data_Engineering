"""Metadata-driven ingestion: source -> landing (immutable) -> Bronze Delta."""
import csv, hashlib, shutil, time, uuid
from datetime import datetime, timedelta
from pathlib import Path

from pyspark.sql import functions as F

from .core import now, spark


class TransientError(Exception):
    pass


def with_retry(lake, fn, what, attempts=None, delay=0.1):
    attempts = attempts or lake.env["max_retries"] + 1
    for i in range(1, attempts + 1):
        try:
            return fn()
        except TransientError as e:
            lake.log("errors", step=what, attempt=i, error=str(e))
            if i == attempts:
                raise
            time.sleep(delay * 2 ** (i - 1))


def window_start(watermark, lookback_hours, fmt):
    """Next extraction starts `lookback` before the last committed watermark."""
    if not watermark:
        return None
    return datetime.strptime(watermark, fmt) - timedelta(hours=lookback_hours)


def extract(source, src_file, watermark):
    """Rows in the window, plus the highest watermark value seen."""
    fmt = source["timestamp_format"].replace("yyyy", "%Y").replace("MM", "%m").replace("dd", "%d") \
        .replace("HH", "%H").replace("mm", "%M").replace("ss", "%S")
    with src_file.open(newline="") as f:
        reader = csv.DictReader(f)
        header, rows = reader.fieldnames, list(reader)
    col = source["watermark_column"]
    if source["load_type"] == "full" or col not in header:
        return header, rows, watermark
    start, out, high = window_start(watermark, source["lookback_hours"], fmt), [], None
    for row in rows:
        try:
            ts = datetime.strptime(row[col], fmt)
        except ValueError:
            out.append(row)  # unparseable: pass through so quality rules see it
            continue
        if start is None or ts > start:
            out.append(row)
            high = max(high or ts, ts)
    high = high.strftime(fmt) if high else watermark
    if watermark and datetime.strptime(watermark, fmt) > datetime.strptime(high, fmt):
        high = watermark
    return header, out, high


def ingest_source(lake, source, src_dir, batch_id, ingest_date, fail_times=0):
    name, run_id, started = source["name"], uuid.uuid4().hex[:12], now()
    remaining = [fail_times]

    def once():
        if remaining[0] > 0:
            remaining[0] -= 1
            raise TransientError("simulated source timeout")
        src_file = Path(src_dir) / source["path"]
        wm = lake.state("watermarks").get(name)
        header, rows, high = extract(source, src_file, wm)
        checksum = hashlib.sha256(src_file.read_bytes()).hexdigest()
        folder = lake.path(f"landing/source={name}/ingest_date={ingest_date}/batch_id={batch_id}")
        folder.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src_file, folder / f"original_{checksum[:12]}_{source['path']}")  # never overwritten
        window = folder / "extract.csv"
        with window.open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=header)
            w.writeheader()
            w.writerows(rows)
        return header, rows, high, checksum, window, wm

    try:
        header, rows, high, checksum, window, wm = with_retry(lake, once, f"extract:{name}")
        df = spark().read.option("header", True).option("inferSchema", False).csv(str(window))
        df = (df.withColumn("_batch_id", F.lit(batch_id)).withColumn("_source", F.lit(name))
              .withColumn("_source_file", F.lit(str(window.relative_to(lake.root))))
              .withColumn("_source_checksum", F.lit(checksum))
              .withColumn("_ingest_date", F.lit(ingest_date))
              .withColumn("_ingested_at", F.current_timestamp()))
        lake.replace_batch(f"bronze/{name}", df, batch_id, partition_by=["_ingest_date"])
    except Exception as e:
        lake.log("pipeline_runs", run_id=run_id, batch_id=batch_id, source=name, start=started, end=now(),
                 status="FAILED", rows_read=0, rows_written=0, error=str(e))
        lake.alert("pipeline_failure", f"ingestion failed for {name}", batch_id=batch_id)
        raise
    lake.log("pipeline_runs", run_id=run_id, batch_id=batch_id, source=name, start=started, end=now(),
             status="SUCCEEDED", rows_read=len(rows), rows_written=len(rows), error=None)
    return {"rows": len(rows), "previous_watermark": wm, "new_watermark": high, "checksum": checksum,
            "columns": header}
