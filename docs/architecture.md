# Architecture

## Deployed versus simulated

**Nothing in this repository has been deployed to Azure.** No subscription was used.

| Layer | Azure design (artefact) | What actually runs here |
|---|---|---|
| Storage | ADLS Gen2, hierarchical namespace | Local folders under `lake/` with the same zone and path convention |
| Ingestion | ADF (`adf/`, `sql/control_tables.sql`), JSON syntax checked only | `ingest.py` + `pipeline.py` driven by `config/sources.json` |
| Processing | Databricks notebooks (`databricks/`), syntax checked only | PySpark in local mode (`silver.py`, `cdc.py`, `gold.py`) |
| Lakehouse | Delta Lake on Databricks | Delta tables written with delta-rs (`deltalake` package) |
| Serving | Azure SQL (`sql/azure_sql_security.sql`), not executed | SQLite database built from published Gold |
| Identity | Entra ID, RBAC/ACL, Unity Catalog | Role matrix check and SQLite authoriser (`security.py`) |
| Monitoring | ADF Monitor, Azure Monitor | `_control/pipeline_runs.jsonl`, `alerts.jsonl` |

Why delta-rs: the build environment could not download the Delta Spark JARs from Maven. The table format is Delta, but the MERGE engine is not the Databricks one, so the notebooks need their own test run before any real use. The notebooks reuse the same standardise, validate and SCD2 functions; their write logic is separate and simpler (no orphan replay, stale/late counts or publish manifest).

## Flow

```
sources -> landing (original file + extract) -> Bronze -> Silver (+quarantine) -> gate -> Gold -> serving
                                                  CDC log -> SCD2 dimensions --^
```

## Zones and path convention

`landing/source=<name>/ingest_date=YYYY-MM-DD/batch_id=<id>/` holds `original_<checksum>_<file>` and `extract.csv`.
Checksum, batch ID and ingestion time are also columns in Bronze.

| Table | Grain / key | Partitioning |
|---|---|---|
| `bronze/<source>` | raw strings per batch | `_ingest_date`: every rerun and audit filters on it, one value per day |
| `bronze/cdc_log` | entity, business_key, source_sequence | none |
| `silver/<entity>` | one row per business key | none: largest is about 16k rows, partitions would only create small files |
| `silver/dim_patient`, `dim_clinic` | one row per version | none |
| `quarantine/records` | rejected rows with reason and payload | none |
| `gold/*` | facts, reconciliation, masked dimensions | none at this scale; partition facts by `month_key` once months reach about 1 GB |

## Incremental window

Window start = last committed watermark minus 24 h lookback. New watermark = highest value seen, never lower than the old one.
It is committed only after Gold is published. Overlapping rows are harmless because MERGE ignores identical rows.
Patients, appointments and billing use `updated_at`; visits use `visit_datetime` and payments `payment_datetime` because the brief gives them no `updated_at`.
Clinics are a full load.

## Rules that make reruns safe

- Bronze: rows of the same batch ID are replaced, not appended again.
- Silver: newest `order_by` value wins; an older version is counted as `stale` and ignored.
- Orphans (parent not yet arrived) stay in quarantine and are retried in later batches.
- CDC: `(entity, key, source_sequence)` is unique; history is rebuilt from the ordered log, so replays change nothing and a late event slots into the past.
- Gold: tables are written, then `gold_manifest.json` (table to version) is replaced atomically. Consumers read the manifest versions, so a half-finished publish is invisible.

**Delete handling:** soft delete (tombstone). Facts keep a valid parent and history stays queryable, while name and date of birth are removed from the dimension history and Silver. They remain in landing, Bronze and the baseline table, so a real erasure request also needs a purge and `VACUUM` there.

## Performance decision

The clinic dimension is broadcast when checking and joining clinic IDs. `evidence/extensions.json` shows the measured plan: broadcast removes one shuffle and replaces a sort-merge join. Timings on a laptop-sized dataset are small and noisy, so the plan change is the meaningful result.

## Known limits

- Gold is rebuilt in full each batch, and dimension history is recomputed in full. Incremental processing therefore saves far less time than it saves rows (`evidence/full_vs_incremental.json`).
- Patient and clinic changes after first load must arrive through CDC. A changed row in `patients.csv` updates Silver but not the SCD2 history.
- A rejected row is re-read only if it is still inside the watermark window, so source corrections must bump the watermark column.
- Several steps collect rows to the driver. That is fine for this data size, not for millions of rows.
- One writer at a time is assumed.

## Scale-test plan

Run `python -m carebridge.run_all --scale 10 --skip-drills` (about 160k appointments), record per-batch seconds, then replace the full Gold rebuild with a MERGE of changed keys and compare. This has not been run.

## Promotion (dev, test, prod)

Environment values live in `config/env/<env>.json`; pass `--env test`. In Azure: connect ADF to this repository, work on feature branches, review by pull request, then deploy the published ARM template with per-environment parameters. The CI workflow runs the tests only; it does not deploy.
