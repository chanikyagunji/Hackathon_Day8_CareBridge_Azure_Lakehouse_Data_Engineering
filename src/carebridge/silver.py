"""Standardise, validate, quarantine, deduplicate and MERGE into Silver.

`prepare` is pure PySpark and is shared with the Databricks notebooks.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

META = ["_batch_id", "_source", "_source_file"]


class SchemaDrift(Exception):
    pass


def check_schema(columns, source, spec):
    """Return (missing required columns, unexpected columns) after column mapping."""
    mapped = {source["column_map"].get(c, c) for c in columns if not c.startswith("_")}
    missing = [c for c, d in spec["columns"].items() if d.get("required") and c not in mapped]
    return missing, sorted(mapped - set(spec["columns"]))


def _normalise_id(col, kind):
    digits = F.regexp_extract(col, r"(\d+)\s*$", 1)
    prefix, width = {"patient": ("P", 6), "clinic": ("C", 2)}[kind]
    return F.when(digits != "", F.concat(F.lit(prefix), F.lpad(digits, width, "0")))


def prepare(df, source, spec):
    """Bronze strings -> typed Silver columns plus `_errors` and `_warnings`."""
    for old, new in source["column_map"].items():
        if old in df.columns and new in df.columns:  # Bronze keeps both names after drift
            df = df.withColumn(new, F.coalesce(new, old)).drop(old)
        elif old in df.columns:
            df = df.withColumnRenamed(old, new)
    for c, d in spec["columns"].items():
        if c not in df.columns:
            df = df.withColumn(c, F.lit(None).cast("string"))
    raw = [F.coalesce(F.col(c).cast("string"), F.lit("~")) for c in spec["columns"]]
    df = df.withColumn("_row_hash", F.sha2(F.concat_ws("|", *raw), 256))

    errors, typed = [], []
    for c, d in spec["columns"].items():
        v = F.trim(F.col(c))
        v = F.when(v != "", v)
        if d.get("upper") or d.get("normalise"):
            v = F.upper(v)
        for src_value, std in {**d.get("synonyms", {}), **source["value_map"].get(c, {})}.items():
            v = F.when(F.upper(v) == src_value, F.lit(std)).otherwise(v)
        if d.get("normalise"):
            out = _normalise_id(v, d["normalise"])
        elif d["type"] == "timestamp":
            out = F.to_utc_timestamp(F.to_timestamp(v, source["timestamp_format"]), source["timezone"])
        elif d["type"] == "date":
            out = F.to_date(v, "yyyy-MM-dd")
        elif d["type"] != "string":
            out = v.cast(d["type"])
        else:
            out = v
        typed.append(out.alias(c))
        errors.append(F.when(v.isNotNull() & out.isNull(), F.lit(f"invalid_{c}")))
        if d.get("required"):
            errors.append(F.when(v.isNull(), F.lit(f"null_{c}")))
        if d.get("allowed"):
            errors.append(F.when(out.isNotNull() & ~out.isin(d["allowed"]), F.lit(f"unknown_{c}")))

    payload = F.to_json(F.struct(*[F.col(c) for c in df.columns if not c.startswith("_")]))
    out = df.select(*typed, *META, "_row_hash", payload.alias("_payload"),
                    F.array(*errors).alias("_field_errors"))
    rules = spec.get("rules", [])
    rej = [F.when(F.expr(x["expr"]), F.lit(x["name"])) for x in rules if x["severity"] == "reject"]
    warn = [F.when(F.expr(x["expr"]), F.lit(x["name"])) for x in rules if x["severity"] == "warn"]
    empty = F.array().cast("array<string>")
    return (out
            .withColumn("_errors", F.filter(F.concat("_field_errors", F.array(*rej) if rej else empty),
                                            lambda x: x.isNotNull()))
            .withColumn("_warnings", F.filter(F.array(*warn) if warn else empty, lambda x: x.isNotNull()))
            .drop("_field_errors"))


def check_refs(df, spec, parents):
    """Add orphan_<column> errors. `parents` maps entity name -> DataFrame."""
    for col, entity in spec["refs"].items():
        key = parents[entity].select(F.col(col).alias(col), F.lit(True).alias("_found")).distinct()
        df = df.join(F.broadcast(key) if entity == "clinics" else key, col, "left")
        df = df.withColumn("_errors", F.when(
            F.col(col).isNotNull() & F.col("_found").isNull(),
            F.concat("_errors", F.array(F.lit(f"orphan_{col}")))).otherwise(F.col("_errors"))).drop("_found")
    return df


def dedupe(df, spec):
    order = [F.col(spec["order_by"]).desc()] if spec["order_by"] else []
    w = Window.partitionBy(spec["key"]).orderBy(*order, F.col("_row_hash").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def _orphan_replays(lake, entity):
    """Earlier rows rejected only because a parent had not arrived yet."""
    return [r for r in lake.rows("quarantine/records")
            if r["entity"] == entity and r["status"] == "OPEN"
            and all(x.startswith("orphan_") for x in r["reasons"].split(","))]


def build(lake, entity, batch_id, batch_seq, previous_watermarks):
    """Process one entity for one batch. Returns its scorecard row."""
    spec, key = lake.entities[entity], lake.entities[entity]["key"]
    target = f"silver/{entity}"
    parts, unexpected = [], []
    replays = _orphan_replays(lake, entity)
    for source in [s for s in lake.sources if s["entity"] == entity]:
        bronze = lake.read(f"bronze/{source['name']}")
        current = lake.state(f"batch_{batch_id}")["ingest"][source["name"]]
        missing, extra = check_schema(current["columns"], source, spec)
        unexpected += [f"{source['name']}.{c}" for c in extra]
        if missing:
            lake.alert("schema_drift", f"{source['name']} is missing {missing}", batch_id=batch_id)
            raise SchemaDrift(f"{source['name']}: required columns missing {missing}; got {current['columns']}")
        rows = bronze.filter(F.col("_batch_id") == batch_id)
        old = [r for r in replays if r["source"] == source["name"]]
        if old:
            again = bronze.join(rows.sparkSession.createDataFrame(
                [(r["batch_id"], r["row_hash"]) for r in old], "_batch_id string, _h string"), "_batch_id")
            again = prepare(again.drop("_h"), source, spec).join(
                rows.sparkSession.createDataFrame([(r["row_hash"],) for r in old], "_row_hash string"),
                "_row_hash", "left_semi").dropDuplicates(["_row_hash"])
            parts.append(again.withColumn("_replayed", F.lit(True)))
        parts.append(prepare(rows, source, spec).withColumn("_replayed", F.lit(False)))
    df = parts[0]
    for p in parts[1:]:
        df = df.unionByName(p)

    parents = {e: lake.read(f"silver/{e}") for e in spec["refs"].values()}
    df = check_refs(df.cache(), spec, parents).cache()
    total = df.count()
    bad = df.filter(F.size("_errors") > 0)
    good = df.filter(F.size("_errors") == 0)
    rejected, accepted = bad.count(), good.count()
    latest = dedupe(good, spec).drop("_errors", "_replayed").withColumn("_batch_seq", F.lit(batch_seq)) \
        .withColumn("_warnings", F.concat_ws(",", "_warnings"))
    latest = latest.drop("_payload").cache()
    duplicates = accepted - latest.count()

    order = spec["order_by"]
    inserted = updated = unchanged = stale = 0
    impact, stale_keys = [], []
    if lake.exists(target):
        t = lake.read(target).select(F.col(key), F.col("_row_hash").alias("_th"), F.col("_batch_seq").alias("_tseq"),
                                     *([F.col(order).alias("_to")] if order else []),
                                     *([F.col("net_amount").alias("_old_net"), F.col("bill_status").alias("_old_status")]
                                       if entity == "billing" else []))
        j = latest.join(t, key, "left")
        is_new = F.col("_th").isNull()
        same = F.col("_th") == F.col("_row_hash")
        older = (F.col(order) < F.col("_to")) | ((F.col(order) == F.col("_to")) & (F.col("_tseq") > batch_seq)) \
            if order else F.lit(False)
        j = j.withColumn("_action", F.when(is_new, "insert").when(same, "unchanged").when(older, "stale")
                         .otherwise("update")).cache()
        counts = {r["_action"]: r["count"] for r in j.groupBy("_action").count().collect()}
        inserted, updated = counts.get("insert", 0), counts.get("update", 0)
        unchanged, stale = counts.get("unchanged", 0), counts.get("stale", 0)
        if stale:
            stale_keys = [r[key] for r in j.filter("_action = 'stale'").select(key).collect()]
        if entity == "billing":
            impact = [r.asDict() for r in j.filter("_action = 'update' AND (net_amount <> _old_net OR bill_status <> _old_status)")
                      .select("bill_id", F.col("_old_net").alias("old_net"), F.col("net_amount").alias("new_net"),
                              F.col("_old_status").alias("old_status"), F.col("bill_status").alias("new_status")).collect()]
        changes = j.filter("_action IN ('insert','update')").select(latest.columns)
        if inserted + updated:
            (lake.table(target).merge(lake.to_arrow(changes), f"t.{key} = s.{key}", source_alias="s",
                                      target_alias="t", merge_schema=True)
             .when_matched_update_all().when_not_matched_insert_all().execute())
    else:
        inserted = latest.count()
        lake.write(target, latest)

    # Late = accepted change whose business date is before the previous watermark.
    late = 0
    wm = previous_watermarks.get(entity)
    business = {"appointments": "appointment_datetime", "visits": "visit_datetime", "billing": "bill_date",
                "payments": "payment_datetime"}.get(entity)
    if wm and business and lake.exists(target):
        late = lake.read(target).filter((F.col("_batch_id") == batch_id) &
                                        (F.to_date(business) < F.lit(wm[:10]).cast("date"))).count()

    _record_quarantine(lake, entity, batch_id, bad, good, replays)

    # Reconciliation: every input row has exactly one outcome, and money matches.
    checks = [("row_balance", total, rejected + duplicates + inserted + updated + unchanged + stale)]
    checks.append(("unique_keys", lake.read(target).count(), lake.read(target).select(key).distinct().count()))
    money = {"billing": "net_amount", "payments": "payment_amount"}.get(entity)
    if money:
        # Stale versions are deliberately not applied, so they are not expected in the target.
        expected = latest.filter(~F.col(key).isin(stale_keys)) if stale_keys else latest
        in_target = lake.read(target).join(expected.select(key), key, "left_semi")
        checks.append((f"{money}_total", expected.agg(F.sum(money)).first()[0] or 0,
                       in_target.agg(F.sum(money)).first()[0] or 0))
    for check, source_value, target_value in checks:
        lake.log("reconciliation", batch_id=batch_id, entity=entity, check=check, source_value=str(source_value),
                 target_value=str(target_value), passed=source_value == target_value)
    for change in impact:
        lake.log("billing_corrections", batch_id=batch_id, **{k: str(v) for k, v in change.items()})

    warnings = latest.filter("_warnings <> ''").count()
    card = dict(batch_id=batch_id, entity=entity, total=total, accepted=accepted, rejected=rejected,
                duplicate=duplicates, inserted=inserted, updated=updated, unchanged=unchanged, stale=stale,
                late_arriving=late, warnings=warnings, replayed=df.filter("_replayed").count(),
                unexpected_columns=",".join(unexpected))
    df.unpersist()
    latest.unpersist()
    return card


def _record_quarantine(lake, entity, batch_id, bad, good, replays):
    name = "quarantine/records"
    key = lake.entities[entity]["key"]
    resolved = {r["_row_hash"] for r in good.filter("_replayed").select("_row_hash").collect()} if replays else set()
    rows = bad.filter("NOT _replayed").select(
        F.col("_batch_id").alias("batch_id"), F.lit(entity).alias("entity"), F.col("_source").alias("source"),
        F.col("_source_file").alias("source_file"), F.col(key).cast("string").alias("record_key"),
        F.concat_ws(",", "_errors").alias("reasons"), F.col("_row_hash").alias("row_hash"),
        F.col("_payload").alias("payload"), F.lit("OPEN").alias("status"))
    if lake.exists(name):
        lake.table(name).delete(f"batch_id = '{batch_id}' AND entity = '{entity}' AND status = 'OPEN'")
        if resolved:
            hashes = ",".join(f"'{h}'" for h in sorted(resolved))
            lake.table(name).update(predicate=f"row_hash IN ({hashes})", updates={"status": "'RESOLVED'"})
    lake.write(name, rows)
