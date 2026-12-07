# Databricks notebook source
# Databricks notebook source
# MAGIC %md
# MAGIC # SmartLogix — Bronze Olist Ingestion (`COPY INTO`)
# MAGIC - Idempotent batch ingestion from `/Volumes/workspace/default/smartlogix_raw/`
# MAGIC - Writes to `workspace.bronze.*`
# MAGIC - Tracks processed files automatically via Delta `COPY INTO`

# COMMAND ----------

RAW_VOLUME_PATH = "/Volumes/workspace/default/smartlogix_raw"
TARGET_CATALOG = "workspace"
TARGET_SCHEMA = "bronze"

# Config-driven table registry: (table_name, file_name, extra_format_options, expected_rows)
OLIST_TABLES = [
    ("customers", "olist_customers_dataset.csv", {}, 99_441),
    ("orders", "olist_orders_dataset.csv", {}, 99_441),
    ("order_items", "olist_order_items_dataset.csv", {}, 112_650),
    ("order_payments", "olist_order_payments_dataset.csv", {}, 103_886),
    ("products", "olist_products_dataset.csv", {}, 32_951),
    ("sellers", "olist_sellers_dataset.csv", {}, 3_095),
    (
        "order_reviews",
        "olist_order_reviews_dataset.csv",
        {"multiLine": "true", "escape": '"'},
        99_224  # True row count once multiline comments are parsed properly
    ),
    ("geolocation", "olist_geolocation_dataset.csv", {}, 1_000_163),
    ("product_category_name_translation", "product_category_name_translation.csv", {}, 71),
]

# COMMAND ----------

def ingest_olist_csv_copy_into(table_name: str, file_name: str, extra_opts: dict):
    """Idempotently ingest a CSV file into a Bronze Delta table using COPY INTO."""
    full_table = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{table_name}"
    file_path = f"{RAW_VOLUME_PATH}/{file_name}"

    # 1. Ensure target table exists (schemaless; schema is merged on first COPY INTO)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {full_table}")

    # 2. Build FORMAT_OPTIONS string
    format_opts = {
        "header": "true",
        "inferSchema": "true",
        **extra_opts
    }
    opts_sql = ",\n        ".join(
        f"'{k}' = '{v}'" for k, v in format_opts.items()
    )

    # 3. Execute idempotent COPY INTO with ingestion metadata
    copy_sql = f"""
    COPY INTO {full_table}
    FROM (
        SELECT
            *,
            current_timestamp() AS ingestion_timestamp,
            _metadata.file_path AS source_file_path
        FROM '{file_path}'
    )
    FILEFORMAT = CSV
    FORMAT_OPTIONS (
        {opts_sql}
    )
    COPY_OPTIONS (
        'mergeSchema' = 'true'
    )
    """

    result_df = spark.sql(copy_sql)
    metrics = result_df.collect()[0]
    print(
        f"{full_table:55} | "
        f"files_loaded={metrics['num_affected_rows'] > 0} | "
        f"rows_loaded={metrics['num_affected_rows']:,}"
    )

# COMMAND ----------

# Run ingestion for all 9 Olist tables
for table_name, file_name, extra_opts, _ in OLIST_TABLES:
    ingest_olist_csv_copy_into(table_name, file_name, extra_opts)

# COMMAND ----------

# Automated Row-Count Audit
audit_rows = []
for table_name, _, _, expected in OLIST_TABLES:
    full_table = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{table_name}"
    actual = spark.table(full_table).count()
    audit_rows.append((table_name, expected, actual, actual == expected))

audit_df = spark.createDataFrame(
    audit_rows,
    ["table_name", "expected_rows", "bronze_rows", "counts_match"]
)
display(audit_df)

# COMMAND ----------

