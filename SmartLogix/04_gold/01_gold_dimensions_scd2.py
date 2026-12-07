# Databricks notebook source
# Databricks notebook source
# MAGIC %md
# MAGIC # SmartLogix — Gold Dimension Tables (with SCD Type 2)
# MAGIC - `workspace.gold.dim_customers` (SCD Type 2)
# MAGIC - `workspace.gold.dim_sellers` (SCD Type 1 + Geolocation enrichment)
# MAGIC - `workspace.gold.dim_products` (SCD Type 1 + English categories & volume)

# COMMAND ----------

from pyspark.sql import functions as F

SILVER = "workspace.silver"
GOLD = "workspace.gold"

# COMMAND ----------

# 1. DIM_CUSTOMERS — SCD Type 2 Implementation
dim_customers_table = f"{GOLD}.dim_customers"

staged_customers = (
    spark.table(f"{SILVER}.customers")
    .select(
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state"
    )
    .withColumn(
        "row_hash",
        F.sha2(
            F.concat_ws(
                "||",
                F.coalesce(F.col("customer_zip_code_prefix"), F.lit("")),
                F.coalesce(F.col("customer_city"), F.lit("")),
                F.coalesce(F.col("customer_state"), F.lit(""))
            ),
            256
        )
    )
)

if not spark.catalog.tableExists(dim_customers_table):
    initial_dim = (
        staged_customers
        .withColumn("customer_sk", F.monotonically_increasing_id())
        .withColumn("effective_from", F.current_timestamp())
        .withColumn("effective_to", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
    )
    initial_dim.write.format("delta").mode("overwrite").saveAsTable(dim_customers_table)
    print(f"CREATED {dim_customers_table} | rows={spark.table(dim_customers_table).count():,}")
else:
    staged_customers.createOrReplaceTempView("_stg_customers")

    # Step A: Identify changed or brand-new customers
    changed_or_new = spark.sql(f"""
        SELECT s.*
        FROM _stg_customers s
        LEFT JOIN {dim_customers_table} t
            ON s.customer_id = t.customer_id AND t.is_current = true
        WHERE t.customer_id IS NULL OR t.row_hash <> s.row_hash
    """)
    changed_or_new.createOrReplaceTempView("_changed_customers")

    # Step B: Expire old current records for changed customers
    spark.sql(f"""
        MERGE INTO {dim_customers_table} AS t
        USING _changed_customers AS s
        ON t.customer_id = s.customer_id AND t.is_current = true
        WHEN MATCHED THEN UPDATE SET
            t.effective_to = current_timestamp(),
            t.is_current = false
    """)

    # Step C: Insert new current versions
    new_versions = (
        changed_or_new
        .withColumn("customer_sk", F.monotonically_increasing_id())
        .withColumn("effective_from", F.current_timestamp())
        .withColumn("effective_to", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
    )
    new_versions.write.format("delta").mode("append").saveAsTable(dim_customers_table)
    print(f"MERGED (SCD2) {dim_customers_table} | total_rows={spark.table(dim_customers_table).count():,}")

# COMMAND ----------

# 2. DIM_SELLERS — Enriched with Geolocation Lookup (Broadcast Join)
geo_df = spark.table(f"{SILVER}.geolocation_zip_lookup").select(
    F.col("zip_code_prefix").alias("seller_zip_code_prefix"),
    F.col("avg_lat").alias("seller_lat"),
    F.col("avg_lng").alias("seller_lng")
)

dim_sellers_df = (
    spark.table(f"{SILVER}.sellers")
    .select("seller_id", "seller_zip_code_prefix", "seller_city", "seller_state")
    .join(F.broadcast(geo_df), on="seller_zip_code_prefix", how="left")
    .withColumn("gold_updated_at", F.current_timestamp())
)

dim_sellers_df.write.format("delta").mode("overwrite").saveAsTable(f"{GOLD}.dim_sellers")
print(f"BUILT {GOLD}.dim_sellers | rows={spark.table(f'{GOLD}.dim_sellers').count():,}")

# COMMAND ----------

# 3. DIM_PRODUCTS — English Category + Package Volume
dim_products_df = (
    spark.table(f"{SILVER}.products")
    .select(
        "product_id",
        F.coalesce(F.col("product_category_name_english"), F.col("product_category_name"), F.lit("unknown")).alias("category_english"),
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm"
    )
    .withColumn(
        "product_volume_cm3",
        F.round(F.col("product_length_cm") * F.col("product_height_cm") * F.col("product_width_cm"), 2)
    )
    .withColumn("gold_updated_at", F.current_timestamp())
)

dim_products_df.write.format("delta").mode("overwrite").saveAsTable(f"{GOLD}.dim_products")
print(f"BUILT {GOLD}.dim_products | rows={spark.table(f'{GOLD}.dim_products').count():,}")

# COMMAND ----------

# Quick SCD Type 2 Idempotency Check
display(spark.sql("""
    SELECT
        COUNT(*) AS total_rows,
        COUNT(DISTINCT customer_id) AS distinct_customers,
        SUM(CASE WHEN is_current = true THEN 1 ELSE 0 END) AS active_rows,
        SUM(CASE WHEN is_current = false THEN 1 ELSE 0 END) AS expired_rows
    FROM workspace.gold.dim_customers
"""))

# COMMAND ----------

