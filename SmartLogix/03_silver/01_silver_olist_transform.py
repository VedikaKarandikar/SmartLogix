# Databricks notebook source
# Databricks notebook source
# MAGIC %md
# MAGIC # SmartLogix — Silver Layer Olist Transformations
# MAGIC - Reads from `workspace.bronze.*`
# MAGIC - Writes cleansed, typed, and idempotent Delta tables to `workspace.silver.*`
# MAGIC - Uses `MERGE INTO` for entity/transactional tables and `overwrite` for lookup tables

# COMMAND ----------

from pyspark.sql import DataFrame, functions as F

BRONZE = "workspace.bronze"
SILVER = "workspace.silver"


def clean_string_cols(df: DataFrame, cols: list[str]) -> DataFrame:
    """Trim whitespace and convert empty/blank strings to NULL."""
    for c in cols:
        df = df.withColumn(
            c,
            F.when(F.trim(F.col(c)) == "", F.lit(None))
             .otherwise(F.trim(F.col(c)))
        )
    return df


def upsert_delta_table(df: DataFrame, target_table: str, merge_keys: list[str]):
    """
    Idempotent Delta upsert using MERGE INTO.
    Creates the table on first run; merges updates/inserts on subsequent runs.
    """
    if not spark.catalog.tableExists(target_table):
        (
            df.write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(target_table)
        )
        print(f"CREATED  {target_table:48} | rows={df.count():,}")
        return

    df.createOrReplaceTempView("_silver_staging")
    join_cond = " AND ".join(f"t.{k} = s.{k}" for k in merge_keys)

    spark.sql(f"""
        MERGE INTO {target_table} AS t
        USING _silver_staging AS s
        ON {join_cond}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    print(f"MERGED   {target_table:48} | total_rows={spark.table(target_table).count():,}")

# COMMAND ----------

# 1. Customers
customers_df = (
    spark.table(f"{BRONZE}.customers")
    .transform(clean_string_cols, ["customer_id", "customer_unique_id", "customer_city", "customer_state"])
    .withColumn("customer_zip_code_prefix", F.lpad(F.col("customer_zip_code_prefix").cast("string"), 5, "0"))
    .withColumn("customer_state", F.upper(F.col("customer_state")))
    .withColumn("silver_updated_at", F.current_timestamp())
)
upsert_delta_table(customers_df, f"{SILVER}.customers", ["customer_id"])

# COMMAND ----------

# 2. Orders (with explicit timestamp casting + delivery delay metrics)
orders_df = (
    spark.table(f"{BRONZE}.orders")
    .transform(clean_string_cols, ["order_id", "customer_id", "order_status"])
    .withColumn("order_status", F.lower(F.col("order_status")))
    .withColumn("order_purchase_timestamp", F.to_timestamp("order_purchase_timestamp"))
    .withColumn("order_approved_at", F.to_timestamp("order_approved_at"))
    .withColumn("order_delivered_carrier_date", F.to_timestamp("order_delivered_carrier_date"))
    .withColumn("order_delivered_customer_date", F.to_timestamp("order_delivered_customer_date"))
    .withColumn("order_estimated_delivery_date", F.to_timestamp("order_estimated_delivery_date"))
    .withColumn(
        "delivery_delay_days",
        F.datediff(F.col("order_delivered_customer_date"), F.col("order_estimated_delivery_date"))
    )
    .withColumn(
        "is_delayed",
        F.when(F.col("delivery_delay_days") > 0, F.lit(True))
         .when(F.col("delivery_delay_days").isNotNull(), F.lit(False))
         .otherwise(F.lit(None))
    )
    .withColumn("silver_updated_at", F.current_timestamp())
)
upsert_delta_table(orders_df, f"{SILVER}.orders", ["order_id"])

# COMMAND ----------

# 3. Order Items
order_items_df = (
    spark.table(f"{BRONZE}.order_items")
    .transform(clean_string_cols, ["order_id", "product_id", "seller_id"])
    .withColumn("order_item_id", F.col("order_item_id").cast("int"))
    .withColumn("shipping_limit_date", F.to_timestamp("shipping_limit_date"))
    .withColumn("price", F.col("price").cast("double"))
    .withColumn("freight_value", F.col("freight_value").cast("double"))
    .withColumn("silver_updated_at", F.current_timestamp())
)
upsert_delta_table(order_items_df, f"{SILVER}.order_items", ["order_id", "order_item_id"])

# COMMAND ----------

# 4. Order Payments
order_payments_df = (
    spark.table(f"{BRONZE}.order_payments")
    .transform(clean_string_cols, ["order_id", "payment_type"])
    .withColumn("payment_sequential", F.col("payment_sequential").cast("int"))
    .withColumn("payment_installments", F.col("payment_installments").cast("int"))
    .withColumn("payment_value", F.col("payment_value").cast("double"))
    .withColumn("silver_updated_at", F.current_timestamp())
)
upsert_delta_table(order_payments_df, f"{SILVER}.order_payments", ["order_id", "payment_sequential"])

# COMMAND ----------

# 5. Products (enriched with English category name via broadcast join)
translation_df = (
    spark.table(f"{BRONZE}.product_category_name_translation")
    .transform(clean_string_cols, ["product_category_name", "product_category_name_english"])
)

products_df = (
    spark.table(f"{BRONZE}.products")
    .transform(clean_string_cols, ["product_id", "product_category_name"])
    .join(F.broadcast(translation_df.select("product_category_name", "product_category_name_english")), on="product_category_name", how="left")
    .withColumn("product_weight_g", F.col("product_weight_g").cast("double"))
    .withColumn("product_length_cm", F.col("product_length_cm").cast("double"))
    .withColumn("product_height_cm", F.col("product_height_cm").cast("double"))
    .withColumn("product_width_cm", F.col("product_width_cm").cast("double"))
    .withColumn("silver_updated_at", F.current_timestamp())
)
upsert_delta_table(products_df, f"{SILVER}.products", ["product_id"])

# COMMAND ----------

# 6. Sellers
sellers_df = (
    spark.table(f"{BRONZE}.sellers")
    .transform(clean_string_cols, ["seller_id", "seller_city", "seller_state"])
    .withColumn("seller_zip_code_prefix", F.lpad(F.col("seller_zip_code_prefix").cast("string"), 5, "0"))
    .withColumn("seller_state", F.upper(F.col("seller_state")))
    .withColumn("silver_updated_at", F.current_timestamp())
)
upsert_delta_table(sellers_df, f"{SILVER}.sellers", ["seller_id"])

# COMMAND ----------

# 7. Order Reviews (composite key: review_id + order_id)
reviews_df = (
    spark.table(f"{BRONZE}.order_reviews")
    .transform(clean_string_cols, ["review_id", "order_id", "review_comment_title", "review_comment_message"])
    .withColumn("review_score", F.col("review_score").cast("int"))
    .withColumn("review_creation_date", F.to_timestamp("review_creation_date"))
    .withColumn("review_answer_timestamp", F.to_timestamp("review_answer_timestamp"))
    .withColumn("silver_updated_at", F.current_timestamp())
)
upsert_delta_table(reviews_df, f"{SILVER}.order_reviews", ["review_id", "order_id"])

# COMMAND ----------

# 8. Geolocation Lookup (deduplicated to 1 row per zip_code_prefix to prevent join fan-out)
geo_lookup_df = (
    spark.table(f"{BRONZE}.geolocation")
    .transform(clean_string_cols, ["geolocation_city", "geolocation_state"])
    .withColumn("zip_code_prefix", F.lpad(F.col("geolocation_zip_code_prefix").cast("string"), 5, "0"))
    .groupBy("zip_code_prefix")
    .agg(
        F.round(F.avg("geolocation_lat"), 6).alias("avg_lat"),
        F.round(F.avg("geolocation_lng"), 6).alias("avg_lng"),
        F.first("geolocation_city", ignorenulls=True).alias("city"),
        F.upper(F.first("geolocation_state", ignorenulls=True)).alias("state")
    )
    .withColumn("silver_updated_at", F.current_timestamp())
)

(
    geo_lookup_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(f"{SILVER}.geolocation_zip_lookup")
)
print(f"REPLACED {SILVER}.geolocation_zip_lookup | rows={spark.table(f'{SILVER}.geolocation_zip_lookup').count():,}")

# COMMAND ----------

# Final Bronze vs. Silver Reconciliation Audit
reconcile_tables = [
    "customers", "orders", "order_items", "order_payments",
    "products", "sellers", "order_reviews"
]

audit = []
for tbl in reconcile_tables:
    b_cnt = spark.table(f"{BRONZE}.{tbl}").count()
    s_cnt = spark.table(f"{SILVER}.{tbl}").count()
    audit.append((tbl, b_cnt, s_cnt, b_cnt == s_cnt))

display(
    spark.createDataFrame(audit, ["table_name", "bronze_rows", "silver_rows", "counts_match"])
)

# COMMAND ----------

