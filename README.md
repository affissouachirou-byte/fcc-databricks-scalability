# Financial Crime Screening Analytics — Databricks Scalability Benchmark

A practical financial crime data engineering portfolio project demonstrating transaction duplicate exclusion, alert linkage, screening KPI reconciliation and observed execution performance on Databricks using PySpark and Delta Lake.

## Architecture

```text
1M synthetic transactions + 200k linked alerts (existing Delta sources)
           | 10x controlled replication, batch-suffixed identifiers
10M transactions + 2M linked alerts (new Delta tables)
           |
Window-based exclusion of every row belonging to a repeated TransactionID
           |
Left join on TransactionID + CustomerID
           |
Group by PaymentChannel → counts, alerts per 1,000, false positive share
           |
Reconciliation and repeated execution timing
```

## Observed results

Recorded in the original Databricks notebook on 18 December 2026; these are historical measurements, not guaranteed runtime targets.

| Metric | Baseline | Scaled |
|---|---:|---:|
| Raw transactions | 1,000,000 | 10,000,000 |
| Clean transactions | 995,905 | 9,959,050 |
| Excluded rows | 4,095 | 40,950 |
| Exclusion rate | 0.4095% | 0.4095% |
| Matched alerts | 200,000 | 2,000,000 |
| Transactions without alerts | 795,905 | 7,959,050 |
| False positive alerts | 127,862 | 1,278,620 |
| False positive share | 63.93% | 63.93% |
| Payment channels | 5 | 5 |

| Measured operation | Baseline median | Scaled median | Time ratio |
|---|---:|---:|---:|
| Duplicate exclusion + count | 0.69 s | 4.60 s | 6.67x |
| Duplicate exclusion, join, KPI aggregation + collect | 0.84 s | 3.31 s | 3.94x |

Three runs per dataset and operation, using Databricks Serverless as reported during the exercise. Per-channel absolute counts increased tenfold and rounded rates remained unchanged. See [benchmark runs](results/benchmark_runs.csv), [channel KPIs](results/channel_kpis.csv), and [validation evidence](results/validation.md).

## KPI definitions

- **TransactionRows:** clean transaction rows after the left join. This is a valid transaction denominator here because the tested alert join is at most one row per transaction/customer pair.
- **AlertRows:** non-null matched alert IDs.
- **FPCount:** alert rows with Decision equal to "False Positive".
- **AlertsPer1000:** 1,000 × AlertRows / TransactionRows.
- **FPSharePct:** 100 × FPCount / AlertRows, null when no alerts. This is a share of generated alerts, not the statistical false positive rate.

## Reproduce in Databricks

1. Use an existing Databricks workspace, Unity Catalog schema and compatible Python Serverless compute. Ensure read access to source tables and permission to create benchmark tables.
2. Provide the two synthetic source Delta tables. The original names are `dbacademy.default.fcas_transactions` and `dbacademy.default.fcas_alerts_linked`. The baseline datasets and their original generator are **not included**; exact historical counts require the original source snapshots.
3. Transactions must have at least TransactionID, CustomerID and PaymentChannel. Alerts must have TransactionID, CustomerID, AlertID and Decision. Use compatible join-key types, non-null alert identifiers and no more than one alert per transaction/customer pair. The historical transaction table has 17 columns and alert table 22 columns.
4. Import [the Python source notebook](notebooks/FCC_Scalability_Benchmark.py) into Databricks. Configure the four source and destination table names. Run the cells in order. Target creation never overwrites existing tables; choose unused names, or deliberately set REUSE_EXISTING = True only for tables constructed from the same source snapshots.
5. Review record counts, join reconciliation and per-channel KPI comparisons, then run the timing cell. The notebook enforces proportional counts and identical rounded rates; with the historical inputs the values should match the results above.

The packaged notebook refactors the executed logic into reusable functions, adds explicit validation assertions and a no-overwrite rerun safeguard. These changes have been syntax-checked, but the packaged version has not itself been rerun on Databricks. The observed results are extracted from the original executed notebook, not from a run of the refactored code. Existing target reuse checks counts and KPI parity, not an exact row-by-row snapshot match.

## Scope and limitations

- This is a controlled 10x expansion. Batch suffixes preserve original duplicate patterns and alert relationships. Other attributes, including customer identifiers, are copied; the records are not independently generated banking events.
- The duplicate rule excludes every row sharing a repeated TransactionID, rather than selecting a surviving row. It is not comprehensive data cleansing or a production FCC screening model.
- Both timed operations are repeated measurements after preceding actions. Cache effects, query plans, table layout and dynamic Serverless resource allocation are uncontrolled. The broader KPI operation was faster than the separate count at 10M; these are separate measurements, not additive component timings.
- Timings exclude generation, table creation, output persistence, job scheduling and cold-start overhead. No fixed-cluster or cost-efficiency claims are made.
- The original baseline was generated outside this notebook. The project is runnable with suitable input tables, not a standalone reproduction of the historical dataset.
- Only aggregate evidence and source code are shared; no raw transaction or customer sample rows, notebook execution metadata or workspace credentials are included.

## Technologies

Databricks, Unity Catalog, Serverless compute, Delta Lake, Apache Spark / PySpark, Python.

## Repository structure

- `notebooks/FCC_Scalability_Benchmark.py` — Databricks source notebook
- `results/benchmark_runs.csv` — all 12 recorded timings
- `results/channel_kpis.csv` — observed KPI values for both datasets
- `results/validation.md` — aggregate validation and evidence notes
