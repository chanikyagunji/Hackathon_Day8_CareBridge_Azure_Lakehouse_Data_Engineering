# Quality gates and failure drills

## Rules

Row level (rejected to `quarantine/records`): null required key or field, unparseable timestamp or number, unknown status, orphan reference (including unknown clinic ID), negative amount, net not equal to gross minus discount.
Warnings (row kept): unknown booking channel.
Duplicates are removed by business key and counted.

Batch level (**critical, blocks Gold**): reject rate above 5% (datasets of 20+ rows), row balance broken, money total mismatch, duplicate key in Silver, dimension key without exactly one current row, malformed CDC event, missing required column.

Row balance: `total = rejected + duplicate + inserted + updated + unchanged + stale`.
Scorecard: `evidence/scorecard.csv`. Reconciliation: `evidence/reconciliation.csv`.

## Drills (`src/carebridge/drills.py`, evidence in `evidence/drills/`)

| # | Incident | Injection | Recovery shown |
|---|---|---|---|
| 1 | Watermark failure | watermark committed after a failed batch, lookback set to 0 | next run would extract 0 rows; restore last committed values, rerun, keys and revenue match a clean run |
| 2 | Duplicate CDC | same CDC file replayed twice | all events counted duplicate, history unchanged |
| 3 | Out of order | older sequence 100 after 102; older bill version | current city unchanged, old event placed in history, stale bill ignored |
| 4 | Schema drift | renamed column; amounts sent as `INR 500.00` | batch stops, Gold unchanged; column mapping added, source fixed, rerun |
| 5 | Partial failure | crash during Gold publication | readers still see previous Gold; rerun executes only the Gold stage |
| 6 | Financial mismatch | 25 bills corrected downwards after payment | bills become overpaid; revenue bridge balances |
| 7 | Transient source error | extract times out | bounded retry succeeds; exhaustion fails and alerts |

Drill 1 sets lookback to 0 on purpose. With the normal 24 h lookback, a short gap would be re-read anyway.
