# Security, privacy and governance

Synthetic data only. This training project is **not** a healthcare compliance certification.

## Identities and least privilege (design)

| Identity (Entra ID) | landing | bronze | silver | quarantine | gold | serving (SQL) |
|---|---|---|---|---|---|---|
| `id-carebridge-ingestion` (ADF managed identity) | rw | rw | - | - | - | - |
| `id-carebridge-transform` (Databricks) | r | r | rw | rw | rw | load |
| `grp-carebridge-analysts` | - | - | - | - | - | read |

On ADLS Gen2: assign RBAC narrowly (no account-wide Contributor) and use POSIX ACLs on each zone folder, including default ACLs so new files inherit them. Note that a `Storage Blob Data *` role at account level overrides folder ACLs, so do not grant it to analysts.
Unity Catalog grants are in `databricks/unity_catalog_grants.sql`; Azure SQL roles and masking in `sql/azure_sql_security.sql`.

## What is demonstrated

`evidence/security_denials.json` shows denied reads and writes for the analyst role. It is a **simulation**: the role check and SQLite authoriser show the intended matrix, but anyone with access to the local files can bypass them.

## Sensitive data

Gold and serving have no `full_name`, `date_of_birth` or `patient_id`. They carry a salted hash (`patient_key`) and a ten-year `age_band`. This is pseudonymisation, not anonymisation: rare combinations of city and age band could still identify someone.

## Secrets

Real deployment: Azure Key Vault holds SQL connection strings and the pseudonym salt (`CAREBRIDGE_SALT`); ADF and Databricks use managed identities for storage. The repository holds no keys. The `dev-only-salt` default is for synthetic data and must be replaced.

## Retention, audit, lineage (policy proposal)

| Data | Retention |
|---|---|
| landing, bronze | 90 days, then delete by lifecycle rule |
| silver, gold | 2 years |
| quarantine | 30 days after resolution |
| audit and run logs | 1 year |

Enable diagnostic settings for Storage, ADF, Databricks, SQL and Key Vault to Log Analytics. Delta time travel only reaches versions not yet removed by `VACUUM` (default retention 7 days). Every Gold fact row carries `batch_id` and `source_file`; `evidence/extensions.json` (E) traces one KPI back to a file checksum.

## Monitoring queries (Log Analytics, not executed)

Failed pipelines:

```kusto
ADFPipelineRun | where Status == "Failed" | summarize count() by PipelineName, bin(TimeGenerated, 1h)
```

Stale data (no successful master run in 26 h):

```kusto
ADFPipelineRun | where PipelineName == "pl_master" and Status == "Succeeded" and TimeGenerated > ago(26h) | count
```
