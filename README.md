# CareBridge Azure Lakehouse (Day 08 hackathon)

Lakehouse for a clinic network: multi-source ingestion, Bronze/Silver/Gold Delta tables, CDC with SCD Type 2, quality gates, reconciliation and reporting. **All data is synthetic.**

> **Status:** runs locally. **Nothing is deployed to Azure.** ADF, Databricks and Azure SQL files are design artefacts that have not been executed. See [docs/architecture.md](docs/architecture.md).

## Run it

Needs Python 3.10+ and Java 17 or 21.

```bash
pip install -r requirements.txt
PYTHONPATH=src python -m carebridge.run_all   # data, 2 batches, queries, drills: about 10 minutes
pytest                                        # about 2 minutes
```

On Windows PowerShell set `$env:PYTHONPATH="src"` first. Local Spark on Windows may also need `winutils`; WSL avoids this.

## Where each requirement is met

| Mission | Code | Evidence |
|---|---|---|
| A Lakehouse foundation | `core.py`, `ingest.py`, docs/architecture.md | Bronze lineage columns |
| B Metadata-driven ingestion | `config/sources.json`, `ingest.py`, `adf/` | `pipeline_runs.csv`, `watermarks_after_*.json` |
| C PySpark and Delta | `silver.py`, `config/entities.json` | `scorecard.csv`, `quarantine.csv` |
| D CDC and SCD2 | `cdc.py`, query `q7_dimension_as_of` | `scd2_patient_history.csv`, `billing_corrections.csv` |
| E Quality and reconciliation | `gold.py`, `silver.py` | `reconciliation.csv`, drill 4 |
| F Serving and analytics | `sql/queries.sql`, `serving.py` | `evidence/queries/` (first 40 rows each) |
| G Security and governance | `security.py`, docs/security_governance.md | `security_denials.json` |
| Failure drills | `drills.py`, docs/quality_and_drills.md | `evidence/drills/` |
| Extensions A to H | `extensions.py`, `.github/workflows/`, `config/env/` | `extensions.json`, `full_vs_incremental.json` |

Code is in `src/carebridge/`, evidence files in `evidence/`.

## Add a new source

Add a source and entity definition like `config/onboarding/lab_results.json` to `config/sources.json` and `config/entities.json`. No pipeline code changes (Gold tables for it would still need writing).
