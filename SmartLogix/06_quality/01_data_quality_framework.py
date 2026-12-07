# Databricks notebook source
# Databricks notebook source
# MAGIC %md
# MAGIC # SmartLogix — Data Quality Framework & Quarantine
# MAGIC - Validates `orders`, `order_items`, and `gps_events` in `workspace.silver`.
# MAGIC - Routes invalid records to `workspace.quarantine.*` with failure reasons.
# MAGIC - Appends run-level metrics to `workspace.quarantine.dq_summary`.

# COMMAND ----------

from datetime import datetime, timezone
from pyspark.sql import DataFrame, functions as F

SILVER = "workspace.silver"
QUARANTINE = "workspace.quarantine"
RUN_TS = datetime.now(timezone.utc)

dq_metrics = []


def evaluate_and_quarantine(
    df: DataFrame,
    dataset_name: str,
    key_cols: list[str],
    rules: dict[str, F.Column],
    quarantine_table: str
):
    """
    Evaluates a dictionary of {rule_name: valid_condition} on a DataFrame.
    - Writes failing rows to `quarantine_table` with `dq_failure_reasons`.
    - Appends summary metrics to `dq_metrics`.
    """
    total_rows = df.count()
    distinct_keys = df.select(*key_cols).distinct().count()
    duplicate_rows = total_rows - distinct_keys

    # Collect all failed rule names per row
    failure_array = F.array(*[
        F.when(~cond | cond.isNull(), F.lit(rule_name))
        for rule_name, cond in rules.items()
    ])

    evaluated_df = df.withColumn(
        "dq_failure_reasons",
        F.filter(failure_array, lambda x: x.isNotNull())
    )

    invalid_df = (
        evaluated_df
        .filter(F.size("dq_failure_reasons") > 0)
        .withColumn("dq_failure_reasons", F.concat_ws(", ", "dq_failure_reasons"))
        .withColumn("quarantined_at", F.lit(RUN_TS))
    )

    invalid_rows = invalid_df.count()
    valid_rows = total_rows - invalid_rows
    failure_pct = round((invalid_rows / total_rows) * 100, 4) if total_rows > 0 else 0.0

    # Save quarantined records (overwrite per run so quarantine reflects latest audit)
    (
        invalid_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(quarantine_table)
    )

    dq_metrics.append({
        "run_timestamp": RUN_TS,
        "dataset_name": dataset_name,
        "total_records": total_rows,
        "valid_records": valid_rows,
        "invalid_records": invalid_rows,
        "duplicate_records": duplicate_rows,
        "failure_percentage": failure_pct,
        "status": "PASS" if invalid_rows == 0 and duplicate_rows == 0 else "WARN"
    })

    print(
        f"{dataset_name:20} | total={total_rows:,} | valid={valid_rows:,} | "
        f"invalid={invalid_rows:,} | dupes={duplicate_rows:,} | fail%={failure_pct}%"
    )

# COMMAND ----------

# 1. Validate Silver Orders (including referential integrity against silver.customers)
APPROVED_STATUSES = [
    "delivered", "shipped", "canceled", "unavailable",
    "invoiced", "processing", "created", "approved"
]

orders_with_cust = (
    spark.table(f"{SILVER}.orders").alias("o")
    .join(
        spark.table(f"{SILVER}.customers").select(F.col("customer_id").alias("_valid_cust_id")),
        F.col("o.customer_id") == F.col("_valid_cust_id"),
        how="left"
    )
)

evaluate_and_quarantine(
    df=orders_with_cust,
    dataset_name="silver.orders",
    key_cols=["order_id"],
    rules={
        "null_order_id": F.col("order_id").isNotNull(),
        "orphan_customer_id": F.col("_valid_cust_id").isNotNull(),
        "invalid_order_status": F.col("order_status").isin(APPROVED_STATUSES),
        "delivery_before_purchase": (
            F.col("order_delivered_customer_date").isNull()
            | (F.col("order_delivered_customer_date") >= F.col("order_purchase_timestamp"))
        ),
    },
    quarantine_table=f"{QUARANTINE}.orders_quarantine"
)

# COMMAND ----------

# 2. Validate Silver Order Items (non-negative price & freight)
evaluate_and_quarantine(
    df=spark.table(f"{SILVER}.order_items"),
    dataset_name="silver.order_items",
    key_cols=["order_id", "order_item_id"],
    rules={
        "null_order_id": F.col("order_id").isNotNull(),
        "negative_price": F.col("price") >= 0,
        "negative_freight": F.col("freight_value") >= 0,
    },
    quarantine_table=f"{QUARANTINE}.order_items_quarantine"
)

# COMMAND ----------

# 3. Validate Silver GPS Events (coordinate bounds & non-negative speed)
evaluate_and_quarantine(
    df=spark.table(f"{SILVER}.gps_events"),
    dataset_name="silver.gps_events",
    key_cols=["event_id"],
    rules={
        "null_vehicle_id": F.col("vehicle_id").isNotNull(),
        "invalid_latitude": F.col("latitude").between(-90, 90),
        "invalid_longitude": F.col("longitude").between(-180, 180),
        "negative_speed": F.col("speed_kmh") >= 0,
    },
    quarantine_table=f"{QUARANTINE}.gps_quarantine"
)

# COMMAND ----------

# 4. Persist Run-Level DQ Summary Table (append mode for historical trend tracking)
dq_summary_df = spark.createDataFrame(dq_metrics)

(
    dq_summary_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(f"{QUARANTINE}.dq_summary")
)

display(spark.table(f"{QUARANTINE}.dq_summary").orderBy(F.desc("run_timestamp"), "dataset_name"))

# COMMAND ----------

