# Databricks notebook source
# MAGIC %md
# MAGIC # Financial crime screening analytics — scalability benchmark
# MAGIC Run on Databricks with access to two existing synthetic Delta source tables. See README.

# COMMAND ----------
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from statistics import median
import time

# Change these names for your Unity Catalog environment.
SOURCE_TRANSACTIONS = "dbacademy.default.fcas_transactions"
SOURCE_ALERTS = "dbacademy.default.fcas_alerts_linked"
TARGET_TRANSACTIONS = "dbacademy.default.fcas_transactions_10m"
TARGET_ALERTS = "dbacademy.default.fcas_alerts_linked_2m"
SCALE = 10
RUNS = 3
# Set True only when existing targets were built from the same source snapshots.
REUSE_EXISTING = False

if len({SOURCE_TRANSACTIONS, SOURCE_ALERTS, TARGET_TRANSACTIONS, TARGET_ALERTS}) != 4:
    raise ValueError("Source and target tables must all be distinct.")

# COMMAND ----------
def exclude_duplicate_ids(df):
    w = Window.partitionBy("TransactionID")
    return (
        df.withColumn("tx_count", F.count("*").over(w))
        .filter(F.col("tx_count") == 1)
        .drop("tx_count")
    )


def replicate(df, identifiers):
    expanded = df.crossJoin(spark.range(SCALE).withColumnRenamed("id", "batch_id"))
    for name in identifiers:
        expanded = expanded.withColumn(
            name,
            F.concat(F.col(name).cast("string"), F.lit("_"),
                     F.col("batch_id").cast("string")),
        )
    return expanded.drop("batch_id")


def materialize_if_missing(df, table):
    if spark.catalog.tableExists(table):
        if not REUSE_EXISTING:
            raise ValueError(f"Target already exists: {table}. Use a new name or explicitly enable reuse.")
    else:
        df.writeTo(table).using("delta").create()
    return spark.table(table)


def validate_alert_keys(df):
    # Non-null IDs are required for count(AlertID) to represent matched alerts.
    invalid = df.filter(
        F.col("AlertID").isNull()
        | F.col("TransactionID").isNull()
        | F.col("CustomerID").isNull()
    ).limit(1).count()
    assert invalid == 0, "Null alert identifiers or join keys"
    multiple = (
        df.groupBy("TransactionID", "CustomerID").count()
        .filter(F.col("count") > 1).limit(1).count()
    )
    assert multiple == 0, "Multiple alert rows per transaction/customer pair"


# COMMAND ----------
df_raw = spark.table(SOURCE_TRANSACTIONS)
df_alerts = spark.table(SOURCE_ALERTS)
if not REUSE_EXISTING and any(
    spark.catalog.tableExists(t) for t in (TARGET_TRANSACTIONS, TARGET_ALERTS)
):
    raise ValueError("Target already exists. Choose new benchmark table names or explicitly enable reuse.")

df_raw_10m = materialize_if_missing(
    replicate(df_raw, ["TransactionID"]), TARGET_TRANSACTIONS
)
df_alerts_2m = materialize_if_missing(
    replicate(df_alerts, ["TransactionID", "AlertID"]), TARGET_ALERTS
)

# COMMAND ----------
df_clean = exclude_duplicate_ids(df_raw)
df_clean_10m = exclude_duplicate_ids(df_raw_10m)

raw_1m, raw_10m = df_raw.count(), df_raw_10m.count()
clean_1m, clean_10m = df_clean.count(), df_clean_10m.count()
alerts_1m, alerts_2m = df_alerts.count(), df_alerts_2m.count()

assert raw_10m == SCALE * raw_1m
assert clean_10m == SCALE * clean_1m
assert alerts_2m == SCALE * alerts_1m
validate_alert_keys(df_alerts)
validate_alert_keys(df_alerts_2m)

for label, raw, clean, alerts in [
    ("baseline", raw_1m, clean_1m, alerts_1m),
    ("scaled", raw_10m, clean_10m, alerts_2m),
]:
    print(f"{label}: raw={raw:,}, clean={clean:,}, removed={raw-clean:,}, alerts={alerts:,}")

# COMMAND ----------
def join_alerts(transactions, alerts):
    return transactions.join(
        alerts.select("TransactionID", "CustomerID", "AlertID", "Decision"),
        on=["TransactionID", "CustomerID"], how="left"
    )


def calculate_metrics(transactions, alerts):
    return (
        join_alerts(transactions, alerts)
        .groupBy("PaymentChannel")
        .agg(
            F.count("*").alias("TransactionRows"),
            F.count("AlertID").alias("AlertRows"),
            F.sum(F.when(F.col("Decision") == "False Positive", 1)
                   .otherwise(0)).alias("FPCount"),
        )
        .withColumn("AlertsPer1000",
                    F.round(1000 * F.col("AlertRows") / F.col("TransactionRows"), 2))
        .withColumn("FPSharePct", F.when(
            F.col("AlertRows") > 0,
            F.round(100 * F.col("FPCount") / F.col("AlertRows"), 2)))
    )


df_metrics_1m = calculate_metrics(df_clean, df_alerts)
df_metrics_10m = calculate_metrics(df_clean_10m, df_alerts_2m)

# Materialize all KPI fields for validation before timing.
rows_1m = {r.PaymentChannel: r.asDict() for r in df_metrics_1m.collect()}
rows_10m = {r.PaymentChannel: r.asDict() for r in df_metrics_10m.collect()}
assert rows_1m.keys() == rows_10m.keys()
for rows, clean, alerts in [(rows_1m, clean_1m, alerts_1m),
                            (rows_10m, clean_10m, alerts_2m)]:
    assert sum(r["TransactionRows"] for r in rows.values()) == clean
    assert sum(r["AlertRows"] for r in rows.values()) == alerts, "Unmatched alerts"
    print(f"Matched alerts: {alerts:,}; transactions without alerts: {clean-alerts:,}")

for channel, base in rows_1m.items():
    scaled = rows_10m[channel]
    for key in ("TransactionRows", "AlertRows", "FPCount"):
        assert scaled[key] == SCALE * base[key], (channel, key)
    for key in ("AlertsPer1000", "FPSharePct"):
        assert scaled[key] == base[key], (channel, key)

display(df_metrics_1m.orderBy("PaymentChannel"))
display(df_metrics_10m.orderBy("PaymentChannel"))

# COMMAND ----------
def benchmark(df, label, action):
    durations = []
    for i in range(RUNS):
        start = time.perf_counter()
        result = df.count() if action == "count" else df.collect()
        elapsed = time.perf_counter() - start
        durations.append(elapsed)
        print(f"{label} | Run {i + 1}: {elapsed:.2f}s")
    print(f"Median execution time: {median(durations):.2f}s")
    return durations


# Repeated, warmed executions, not a cold-start or full ETL benchmark.
benchmark(df_clean, "baseline: duplicate exclusion", "count")
benchmark(df_clean_10m, "scaled: duplicate exclusion", "count")
benchmark(df_metrics_1m, "baseline: analytical transformation", "collect")
benchmark(df_metrics_10m, "scaled: analytical transformation", "collect")
