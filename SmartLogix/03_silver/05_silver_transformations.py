# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Layer — Cleaning and Standardization Rules
# MAGIC
# MAGIC ## Purpose
# MAGIC Create consistent, analysis-ready Delta tables from Bronze while preserving traceability to the source data.
# MAGIC
# MAGIC ## General rules
# MAGIC - Read from Bronze; never modify Bronze tables.
# MAGIC - Standardize column names and data types where needed.
# MAGIC - Trim whitespace from text fields where appropriate.
# MAGIC - Convert blank strings to null only where the field is genuinely missing.
# MAGIC - Do not replace nulls with guessed values.
# MAGIC - Validate candidate keys and relationships before using them in joins.
# MAGIC - Do not remove duplicates without a documented key and rule.
# MAGIC - Keep `ingestion_timestamp` and `source_file_path` for lineage.
# MAGIC - Record material row-count changes and the reason for each change.
# MAGIC
# MAGIC ## Table-specific rules
# MAGIC
# MAGIC | Table | Silver-layer checks and intended treatment |
# MAGIC |---|---|
# MAGIC | Customers | Check customer identifiers, postal-code field, and location fields; standardize types and text. |
# MAGIC | Orders | Check order identifiers and status; parse purchase, approval, carrier, delivery, and estimated-delivery timestamps where present. |
# MAGIC | Order Items | Validate the composite key (`order_id`, `order_item_id`); check product/seller references and numeric price/freight fields. |
# MAGIC | Order Payments | Validate the composite key (`order_id`, `payment_sequential`); check payment type and numeric payment fields. |
# MAGIC | Products | Check product identifiers, category text, and numeric product attributes; retain unknown values as null unless a rule is justified. |
# MAGIC | Sellers | Check seller identifiers, postal-code field, and location fields; standardize types and text. |
# MAGIC | Order Reviews | Check review/order identifiers and review fields. `review_id` was observed to repeat in Bronze, so do not deduplicate by `review_id` alone. Preserve records unless a defensible rule is established. |
# MAGIC | Geolocation | Check postal-code and coordinate fields. Do not assume postal-code prefix is unique; multiple coordinates may be valid. |
# MAGIC | Category Translation | Check source category names and translated names; validate the category lookup relationship before joining. |
# MAGIC
# MAGIC ## Validation before publishing Silver tables
# MAGIC - Confirm expected columns and data types.
# MAGIC - Check required identifiers for nulls.
# MAGIC - Check candidate-key uniqueness where the key is expected to be unique.
# MAGIC - Check foreign-key matches where applicable.
# MAGIC - Compare Bronze and Silver row counts and explain any difference.

# COMMAND ----------

bronze_tables = [
    "bronze_customers",
    "bronze_orders",
    "bronze_order_items",
    "bronze_order_payments",
    "bronze_products",
    "bronze_sellers",
    "bronze_order_reviews",
    "bronze_geolocation",
    "bronze_product_category_name_translation",
]

for table in bronze_tables:
    print(f"\n--- {table} ---")
    spark.table(f"workspace.default.{table}").printSchema()

# COMMAND ----------

from pyspark.sql import functions as F

key_checks = {
    "bronze_customers": ["customer_id"],
    "bronze_orders": ["order_id"],
    "bronze_order_items": ["order_id", "order_item_id"],
    "bronze_order_payments": ["order_id", "payment_sequential"],
    "bronze_products": ["product_id"],
    "bronze_sellers": ["seller_id"],
    "bronze_product_category_name_translation": ["product_category_name"],
}

for table, keys in key_checks.items():
    df = spark.table(f"workspace.default.{table}")

    null_condition = None
    for key in keys:
        condition = F.col(key).isNull()
        null_condition = condition if null_condition is None else (null_condition | condition)

    null_key_rows = df.filter(null_condition).count()

    duplicate_groups = (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    print(
        f"{table}: null-key rows={null_key_rows:,}, "
        f"duplicate key groups={duplicate_groups:,}"
    )

# Reviews: review_id was previously observed to repeat.
# Check nulls, but do not treat review_id as a unique key.
reviews = spark.table("workspace.default.bronze_order_reviews")
print(
    "bronze_order_reviews: "
    f"null review_id rows={reviews.filter(F.col('review_id').isNull()).count():,}, "
    f"null order_id rows={reviews.filter(F.col('order_id').isNull()).count():,}"
)

# COMMAND ----------

reviews = spark.table("workspace.default.bronze_order_reviews")

print("Review record counts:")
print(f"Total rows: {reviews.count():,}")
print(f"Null review_id: {reviews.filter(F.col('review_id').isNull()).count():,}")
print(f"Null order_id: {reviews.filter(F.col('order_id').isNull()).count():,}")
print(
    "Both IDs null: "
    f"{reviews.filter(F.col('review_id').isNull() & F.col('order_id').isNull()).count():,}"
)

print("Sample rows with a null order_id:")
display(reviews.filter(F.col("order_id").isNull()).limit(10))

print("Row with a null review_id:")
display(reviews.filter(F.col("review_id").isNull()))

# COMMAND ----------

reviews = spark.table("workspace.default.bronze_order_reviews")

print("Rows with null order_id:")
display(
    reviews
    .filter(F.col("order_id").isNull())
    .select(
        "review_id",
        "order_id",
        "review_score",
        "review_creation_date",
        "review_answer_timestamp"
    )
    .limit(5)
)

print("Row with null review_id:")
display(
    reviews
    .filter(F.col("review_id").isNull())
    .select(
        "review_id",
        "order_id",
        "review_score",
        "review_creation_date",
        "review_answer_timestamp"
    )
)


# COMMAND ----------

from pyspark.sql import functions as F

raw_path = "/Volumes/workspace/default/smartlogix_raw/"

reviews_multiline_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .option("multiLine", "true")
    .csv(raw_path + "olist_order_reviews_dataset.csv")
)

print(f"Rows with multiline enabled: {reviews_multiline_df.count():,}")

print(
    "Null order_id rows: "
    f"{reviews_multiline_df.filter(F.col('order_id').isNull()).count():,}"
)

print(
    "Null review_id rows: "
    f"{reviews_multiline_df.filter(F.col('review_id').isNull()).count():,}"
)

display(
    reviews_multiline_df
    .filter(
        F.col("order_id").isNull() | F.col("review_id").isNull()
    )
    .select(
        "review_id",
        "order_id",
        "review_score",
        "review_comment_title",
        "review_comment_message",
        "review_creation_date",
        "review_answer_timestamp"
    )
    .limit(10)
)

# COMMAND ----------

from pyspark.sql import functions as F

raw_path = "/Volumes/workspace/default/smartlogix_raw/"

reviews_profile_read = (
    spark.read
    .format("csv")
    .option("header", True)
    .option("inferSchema", True)
    .option("multiLine", True)
    .option("escape", '"')
    .load(raw_path + "olist_order_reviews_dataset.csv")
)

print(f"Rows parsed: {reviews_profile_read.count():,}")
print(
    "Null review_id rows: "
    f"{reviews_profile_read.filter(F.col('review_id').isNull()).count():,}"
)
print(
    "Null order_id rows: "
    f"{reviews_profile_read.filter(F.col('order_id').isNull()).count():,}"
)

display(
    reviews_profile_read
    .filter(
        F.col("review_id").isNull() | F.col("order_id").isNull()
    )
    .limit(10)
)

# COMMAND ----------

from pyspark.sql import functions as F

raw_path = "/Volumes/workspace/default/smartlogix_raw/"
reviews_file = raw_path + "olist_order_reviews_dataset.csv"
reviews_table = "workspace.default.bronze_order_reviews"

reviews_corrected_df = (
    spark.read
    .format("csv")
    .option("header", True)
    .option("inferSchema", True)
    .option("multiLine", True)
    .option("escape", '"')
    .csv(reviews_file)
    .withColumn("review_score", F.col("review_score").cast("string"))
    .withColumn("review_creation_date", F.col("review_creation_date").cast("string"))
    .withColumn("review_answer_timestamp", F.col("review_answer_timestamp").cast("string"))
)

bronze_reviews_corrected_df = (
    reviews_corrected_df
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("source_file_path", F.lit(reviews_file))
)

(
    bronze_reviews_corrected_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(reviews_table)
)

saved_reviews_df = spark.table(reviews_table)

print(f"Corrected Bronze rows: {saved_reviews_df.count():,}")
print(f"Null review_id: {saved_reviews_df.filter(F.col('review_id').isNull()).count():,}")
print(f"Null order_id: {saved_reviews_df.filter(F.col('order_id').isNull()).count():,}")
saved_reviews_df.printSchema()

# COMMAND ----------

