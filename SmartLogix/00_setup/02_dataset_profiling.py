# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC # SmartLogix — Dataset Profiling
# MAGIC
# MAGIC ## Objective
# MAGIC Perform initial data profiling on the Olist e-commerce datasets.
# MAGIC
# MAGIC ## Profiling scope
# MAGIC - File size and record count
# MAGIC - Schema and data types
# MAGIC - Null values
# MAGIC - Duplicate records
# MAGIC - Column-level statistics
# MAGIC - Key candidate analysis
# MAGIC - Data quality observations
# MAGIC
# MAGIC ## Important
# MAGIC This notebook is for profiling and discovery.
# MAGIC No source data is modified.
# MAGIC

# COMMAND ----------

spark.sql("SHOW CATALOGS").show(truncate=False)

# COMMAND ----------

spark.sql("SHOW SCHEMAS IN workspace").show(truncate=False)

# COMMAND ----------

spark.sql("""
CREATE VOLUME IF NOT EXISTS workspace.default.smartlogix_raw
""")

print("SmartLogix raw volume is ready!")

# COMMAND ----------

spark.sql("""
SHOW VOLUMES IN workspace.default
""").show(truncate=False)

# COMMAND ----------

volume_path = "/Volumes/workspace/default/smartlogix_raw/"

files = dbutils.fs.ls(volume_path)

for file in files:
    print(f"Name: {file.name}")
    print(f"Path: {file.path}")
    print(f"Size: {file.size:,} bytes")
    print("-" * 50)

# COMMAND ----------

csv_files = [
    file for file in dbutils.fs.ls(volume_path)
    if file.name.lower().endswith(".csv")
]

print(f"CSV files found: {len(csv_files)}")

for file in csv_files:
    print(file.name)

# COMMAND ----------

# MAGIC %md
# MAGIC # SmartLogix — Automated Dataset Profiling Framework
# MAGIC
# MAGIC ## Objective
# MAGIC Build a reusable PySpark utility to profile all incoming Olist CSV datasets.
# MAGIC
# MAGIC ## Profiling dimensions
# MAGIC - Dataset inventory
# MAGIC - Schema inspection
# MAGIC - Record counts
# MAGIC - Null analysis
# MAGIC - Duplicate analysis
# MAGIC - Column-level statistics
# MAGIC - Key integrity investigation
# MAGIC
# MAGIC ## Constraints
# MAGIC - Raw files must remain unchanged.
# MAGIC - Profiling is read-only.
# MAGIC - All datasets are processed from the Unity Catalog Volume.
# MAGIC - Profiling results will inform our ingestion and data modelling design.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import types as T
from functools import reduce

BASE_PATH = "/Volumes/workspace/default/smartlogix_raw/"

file_listing = dbutils.fs.ls(BASE_PATH)

csv_files = [
    f for f in file_listing
    if f.name.lower().endswith(".csv")
]

print(f"CSV files discovered: {len(csv_files)}")

for f in sorted(csv_files, key=lambda x: x.name):
    print(f"{f.name:55} {f.size:,} bytes")

# COMMAND ----------

def load_csv_for_profiling(file_path):
    """
    Load a CSV file for exploratory profiling.

    This function does not modify the source file.
    """
    return (
        spark.read
        .format("csv")
        .option("header", True)
        .option("inferSchema", True)
        .option("multiLine", True)
        .option("escape", '"')
        .load(file_path)
    )

# COMMAND ----------

dataset_inventory = []

for file_info in sorted(csv_files, key=lambda x: x.name):

    file_path = file_info.path
    file_name = file_info.name

    print(f"Profiling inventory: {file_name}")

    df = load_csv_for_profiling(file_path)

    dataset_inventory.append({
        "dataset_name": file_name,
        "file_size_bytes": file_info.size,
        "row_count": df.count(),
        "column_count": len(df.columns),
        "columns": ", ".join(df.columns)
    })

inventory_df = spark.createDataFrame(dataset_inventory)

display(
    inventory_df.orderBy("dataset_name")
)

# COMMAND ----------

schema_report = []

for file_info in sorted(csv_files, key=lambda x: x.name):

    df = load_csv_for_profiling(file_info.path)

    for field in df.schema.fields:
        schema_report.append({
            "dataset_name": file_info.name,
            "column_name": field.name,
            "data_type": field.dataType.simpleString(),
            "nullable": field.nullable
        })

schema_df = spark.createDataFrame(schema_report)

display(
    schema_df.orderBy("dataset_name", "column_name")
)

# COMMAND ----------

null_report = []

for file_info in sorted(csv_files, key=lambda x: x.name):

    df = load_csv_for_profiling(file_info.path)

    expressions = [
        F.count(
            F.when(F.col(column_name).isNull(), 1)
        ).alias(column_name)
        for column_name in df.columns
    ]

    null_counts = df.agg(*expressions).collect()[0]

    total_rows = df.count()

    for column_name in df.columns:

        null_count = null_counts[column_name]

        null_report.append({
            "dataset_name": file_info.name,
            "column_name": column_name,
            "null_count": int(null_count),
            "total_rows": total_rows,
            "null_percentage": (
                round((null_count / total_rows) * 100, 2)
                if total_rows > 0 else 0
            )
        })

null_df = spark.createDataFrame(null_report)

display(
    null_df
    .filter(F.col("null_count") > 0)
    .orderBy(
        F.desc("null_percentage"),
        "dataset_name"
    )
)

# COMMAND ----------

duplicate_report = []

for file_info in sorted(csv_files, key=lambda x: x.name):

    df = load_csv_for_profiling(file_info.path)

    total_rows = df.count()
    distinct_rows = df.dropDuplicates().count()

    duplicate_rows = total_rows - distinct_rows

    duplicate_report.append({
        "dataset_name": file_info.name,
        "total_rows": total_rows,
        "distinct_rows": distinct_rows,
        "exact_duplicate_rows": duplicate_rows,
        "duplicate_percentage": (
            round((duplicate_rows / total_rows) * 100, 2)
            if total_rows > 0 else 0
        )
    })

duplicate_df = spark.createDataFrame(duplicate_report)

display(
    duplicate_df.orderBy(
        F.desc("exact_duplicate_rows")
    )
)

# COMMAND ----------

key_candidates = {
    "olist_orders_dataset.csv": ["order_id"],
    "olist_customers_dataset.csv": ["customer_id"],
    "olist_products_dataset.csv": ["product_id"],
    "olist_sellers_dataset.csv": ["seller_id"],
    "olist_order_items_dataset.csv": [
        "order_id", "order_item_id"
    ],
    "olist_order_payments_dataset.csv": [
        "order_id", "payment_sequential"
    ],
    "olist_order_reviews_dataset.csv": ["review_id"],
    "product_category_name_translation.csv": [
        "product_category_name"
    ]
}

key_report = []

for file_info in sorted(csv_files, key=lambda x: x.name):

    if file_info.name not in key_candidates:
        continue

    df = load_csv_for_profiling(file_info.path)
    keys = key_candidates[file_info.name]

    # Check whether the expected key columns exist
    missing_keys = [
        key for key in keys if key not in df.columns
    ]

    if missing_keys:
        print(f"WARNING: Missing key columns in {file_info.name}: {missing_keys}")
        continue

    total_rows = df.count()

    # Count rows with missing key values
    null_key_condition = reduce(
        lambda a, b: a | b,
        [F.col(key).isNull() for key in keys]
    )

    null_key_rows = df.filter(null_key_condition).count()

    # Count distinct combinations of candidate key columns
    distinct_key_count = df.select(*keys).distinct().count()

    duplicate_key_rows = total_rows - distinct_key_count

    key_report.append({
        "dataset_name": file_info.name,
        "candidate_key": ", ".join(keys),
        "total_rows": total_rows,
        "distinct_key_combinations": distinct_key_count,
        "duplicate_key_rows": duplicate_key_rows,
        "null_key_rows": null_key_rows,
        "key_uniqueness_percentage": (
            round((distinct_key_count / total_rows) * 100, 2)
            if total_rows > 0 else 0
        )
    })

key_df = spark.createDataFrame(key_report)

display(key_df.orderBy("dataset_name"))

# COMMAND ----------

# MAGIC %md
# MAGIC Key anomaly detection

# COMMAND ----------

# Identify datasets with candidate-key anomalies

display(
    key_df
    .filter(
        (F.col("duplicate_key_rows") > 0) |
        (F.col("null_key_rows") > 0)
    )
)

# COMMAND ----------

# Inspect duplicate candidate-key values

for file_info in sorted(csv_files, key=lambda x: x.name):

    if file_info.name not in key_candidates:
        continue

    df = load_csv_for_profiling(file_info.path)
    keys = key_candidates[file_info.name]

    duplicate_keys = (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .orderBy(F.desc("count"))
    )

    duplicate_count = duplicate_keys.count()

    if duplicate_count > 0:
        print(f"\nDataset: {file_info.name}")
        print(f"Candidate key: {keys}")
        print(f"Duplicate key groups: {duplicate_count}")

        display(duplicate_keys.limit(20))

# COMMAND ----------

# Load the review dataset
reviews_df = load_csv_for_profiling(
    "/Volumes/workspace/default/smartlogix_raw/olist_order_reviews_dataset.csv"
)

# Find review IDs that occur more than once
duplicate_review_ids = (
    reviews_df
    .groupBy("review_id")
    .count()
    .filter(F.col("count") > 1)
    .select("review_id")
)

print("Duplicate review IDs:", duplicate_review_ids.count())

# Retrieve the full records belonging to duplicated review IDs
duplicate_review_records = (
    reviews_df
    .join(duplicate_review_ids, on="review_id", how="inner")
    .orderBy("review_id")
)

display(duplicate_review_records.limit(50))

# COMMAND ----------

# Check whether the duplicated review records are identical across all columns

exact_duplicate_reviews = (
    duplicate_review_records
    .groupBy(*reviews_df.columns)
    .count()
    .filter(F.col("count") > 1)
)

display(exact_duplicate_reviews)

# COMMAND ----------

# Total records associated with duplicated review IDs
total_duplicate_records = duplicate_review_records.count()

# Records that are unique across all columns
distinct_full_records = duplicate_review_records.dropDuplicates().count()

# Exact duplicate rows
exact_duplicate_rows = total_duplicate_records - distinct_full_records

print(f"Total records with duplicated review IDs: {total_duplicate_records}")
print(f"Distinct full records: {distinct_full_records}")
print(f"Exact duplicate rows: {exact_duplicate_rows}")

# COMMAND ----------

# Frequency distribution of duplicated review IDs

review_id_frequency = (
    reviews_df
    .groupBy("review_id")
    .count()
    .filter(F.col("count") > 1)
)

print("Number of duplicated review_id groups:", review_id_frequency.count())

display(
    review_id_frequency
    .orderBy(F.desc("count"))
)

# COMMAND ----------

# Select one duplicated review ID for detailed inspection
sample_review_id = (
    review_id_frequency
    .orderBy(F.desc("count"))
    .first()["review_id"]
)

print(f"Sample duplicated review_id: {sample_review_id}")

display(
    reviews_df
    .filter(F.col("review_id") == sample_review_id)
)

# COMMAND ----------

# Compare all records for the selected duplicate review ID

sample_records = (
    reviews_df
    .filter(F.col("review_id") == sample_review_id)
)

display(sample_records)

# Count unique values for every column among the selected records

comparison = sample_records.agg(
    *[
        F.countDistinct(F.col(c)).alias(c)
        for c in reviews_df.columns
    ]
)

display(comparison)

# COMMAND ----------

