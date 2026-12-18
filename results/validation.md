# Recorded validation evidence

Source: user-supplied Databricks export, FCC_Scalability_Benchmark.ipynb. Aggregate output values extracted from the notebook; cell numbers below are one-based in the original notebook. The original export is not included, to avoid publishing sample records and internal metadata.

| Control | Recorded result | Original cell |
|---|---|---:|
| Baseline raw / clean / removed | 1,000,000 / 995,905 / 4,095 | 2 |
| Scaled raw / clean / removed | 10,000,000 / 9,959,050 / 40,950 | 6 |
| Duplicate-exclusion timing | 3 runs at each volume | 7 |
| Original alerts / transaction-customer groups with more than one row | 200,000 / 0 | 8 |
| Generated alert rows | 2,000,000 | 9 |
| Persisted alert table count | 2,000,000 | 11 |
| Scaled joined count / matched non-null alert IDs / rows without alert IDs | 9,959,050 / 2,000,000 / 7,959,050 | 13 |
| Scaled channel KPIs | 5 payment channels | 14 |
| Baseline channel KPIs | 5 payment channels | 16 |
| Analytical transformation timing | 3 runs at each volume | 17 |

## Verification notes

- All five channels have scaled transaction, alert and false positive counts exactly ten times the baseline and identical rounded rates. CSV totals reconcile to recorded counts.
- The original alert table creation attempt in cell 10 reported TABLE_OR_VIEW_ALREADY_EXISTS; the already-existing table was read and counted successfully in cell 11, with batch-suffixed IDs visible in sample rows. This is recorded execution evidence, not a clean run from an empty catalog.
- The separate preliminary single-run count timing in the exported notebook was 0.75 seconds. It is excluded from the three-run benchmark comparison.
- No independent execution of the refactored notebook has been performed. New validation assertions and rerun safeguards require a Databricks execution to confirm runtime behavior.
