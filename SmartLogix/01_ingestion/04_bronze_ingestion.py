# Databricks notebook source
raw_path = "/Volumes/workspace/default/smartlogix_raw/"

display(dbutils.fs.ls(raw_path))

# COMMAND ----------

customers_path = raw_path + "olist_customers_dataset.csv"

customers_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(customers_path)
)

display(customers_df.limit(5))
customers_df.printSchema()

# COMMAND ----------

customers_row_count = customers_df.count()
print(f"Customers source row count: {customers_row_count:,}")

# COMMAND ----------

from pyspark.sql import functions as F

table_name = "workspace.default.bronze_customers"

if spark.catalog.tableExists(table_name):
    raise RuntimeError(
        f"{table_name} already exists. Stop and check it before writing."
    )

bronze_customers_df = (
    customers_df
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("source_file_path", F.col("_metadata.file_path"))
)

(
    bronze_customers_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(table_name)
)

print(f"Created {table_name}")

# COMMAND ----------

saved_customers_df = spark.table("workspace.default.bronze_customers")

bronze_row_count = saved_customers_df.count()

print(f"Source rows: {customers_row_count:,}")
print(f"Bronze rows: {bronze_row_count:,}")
print(f"Row counts match: {customers_row_count == bronze_row_count}")

display(saved_customers_df.limit(5))

# COMMAND ----------

orders_path = raw_path + "olist_orders_dataset.csv"

orders_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(orders_path)
)

orders_source_count = orders_df.count()
print(f"Orders source rows: {orders_source_count:,}")

orders_table = "workspace.default.bronze_orders"

if spark.catalog.tableExists(orders_table):
    raise RuntimeError(
        f"{orders_table} already exists. Stop and check it before writing."
    )

bronze_orders_df = (
    orders_df
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("source_file_path", F.col("_metadata.file_path"))
)

(
    bronze_orders_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(orders_table)
)

orders_saved_count = spark.table(orders_table).count()

print(f"Orders Bronze rows: {orders_saved_count:,}")
print(f"Row counts match: {orders_source_count == orders_saved_count}")

# COMMAND ----------

order_items_path = raw_path + "olist_order_items_dataset.csv"

order_items_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(order_items_path)
)

order_items_source_count = order_items_df.count()
print(f"Order items source rows: {order_items_source_count:,}")

order_items_table = "workspace.default.bronze_order_items"

if spark.catalog.tableExists(order_items_table):
    raise RuntimeError(
        f"{order_items_table} already exists. Stop and check it before writing."
    )

bronze_order_items_df = (
    order_items_df
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("source_file_path", F.col("_metadata.file_path"))
)

(
    bronze_order_items_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(order_items_table)
)

order_items_saved_count = spark.table(order_items_table).count()

print(f"Order items Bronze rows: {order_items_saved_count:,}")
print(
    f"Row counts match: "
    f"{order_items_source_count == order_items_saved_count}"
)

# COMMAND ----------

order_payments_path = raw_path + "olist_order_payments_dataset.csv"

order_payments_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(order_payments_path)
)

order_payments_source_count = order_payments_df.count()
print(f"Order payments source rows: {order_payments_source_count:,}")

order_payments_table = "workspace.default.bronze_order_payments"

if spark.catalog.tableExists(order_payments_table):
    raise RuntimeError(
        f"{order_payments_table} already exists. Stop and check it before writing."
    )

bronze_order_payments_df = (
    order_payments_df
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("source_file_path", F.col("_metadata.file_path"))
)

(
    bronze_order_payments_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(order_payments_table)
)

order_payments_saved_count = spark.table(order_payments_table).count()

print(f"Order payments Bronze rows: {order_payments_saved_count:,}")
print(
    f"Row counts match: "
    f"{order_payments_source_count == order_payments_saved_count}"
)

# COMMAND ----------

products_path = raw_path + "olist_products_dataset.csv"

products_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(products_path)
)

products_source_count = products_df.count()
print(f"Products source rows: {products_source_count:,}")

products_table = "workspace.default.bronze_products"

if spark.catalog.tableExists(products_table):
    raise RuntimeError(
        f"{products_table} already exists. Stop and check it before writing."
    )

bronze_products_df = (
    products_df
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("source_file_path", F.col("_metadata.file_path"))
)

(
    bronze_products_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(products_table)
)

products_saved_count = spark.table(products_table).count()

print(f"Products Bronze rows: {products_saved_count:,}")
print(f"Row counts match: {products_source_count == products_saved_count}")

# COMMAND ----------

sellers_path = raw_path + "olist_sellers_dataset.csv"

sellers_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(sellers_path)
)

sellers_source_count = sellers_df.count()
print(f"Sellers source rows: {sellers_source_count:,}")

sellers_table = "workspace.default.bronze_sellers"

if spark.catalog.tableExists(sellers_table):
    raise RuntimeError(
        f"{sellers_table} already exists. Stop and check it before writing."
    )

bronze_sellers_df = (
    sellers_df
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("source_file_path", F.col("_metadata.file_path"))
)

(
    bronze_sellers_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(sellers_table)
)

sellers_saved_count = spark.table(sellers_table).count()

print(f"Sellers Bronze rows: {sellers_saved_count:,}")
print(f"Row counts match: {sellers_source_count == sellers_saved_count}")

# COMMAND ----------

order_reviews_path = raw_path + "olist_order_reviews_dataset.csv"

order_reviews_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(order_reviews_path)
)

order_reviews_source_count = order_reviews_df.count()
print(f"Order reviews source rows: {order_reviews_source_count:,}")

order_reviews_table = "workspace.default.bronze_order_reviews"

if spark.catalog.tableExists(order_reviews_table):
    raise RuntimeError(
        f"{order_reviews_table} already exists. Stop and check it before writing."
    )

bronze_order_reviews_df = (
    order_reviews_df
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("source_file_path", F.col("_metadata.file_path"))
)

(
    bronze_order_reviews_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(order_reviews_table)
)

order_reviews_saved_count = spark.table(order_reviews_table).count()

print(f"Order reviews Bronze rows: {order_reviews_saved_count:,}")
print(
    f"Row counts match: "
    f"{order_reviews_source_count == order_reviews_saved_count}"
)

# COMMAND ----------

geolocation_path = raw_path + "olist_geolocation_dataset.csv"

geolocation_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(geolocation_path)
)

geolocation_source_count = geolocation_df.count()
print(f"Geolocation source rows: {geolocation_source_count:,}")

geolocation_table = "workspace.default.bronze_geolocation"

if spark.catalog.tableExists(geolocation_table):
    raise RuntimeError(
        f"{geolocation_table} already exists. Stop and check it before writing."
    )

bronze_geolocation_df = (
    geolocation_df
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("source_file_path", F.col("_metadata.file_path"))
)

(
    bronze_geolocation_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(geolocation_table)
)

geolocation_saved_count = spark.table(geolocation_table).count()

print(f"Geolocation Bronze rows: {geolocation_saved_count:,}")
print(
    f"Row counts match: "
    f"{geolocation_source_count == geolocation_saved_count}"
)

# COMMAND ----------

category_translation_path = (
    raw_path + "product_category_name_translation.csv"
)

category_translation_df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(category_translation_path)
)

category_translation_source_count = category_translation_df.count()
print(
    f"Category translation source rows: "
    f"{category_translation_source_count:,}"
)

category_translation_table = (
    "workspace.default.bronze_product_category_name_translation"
)

if spark.catalog.tableExists(category_translation_table):
    raise RuntimeError(
        f"{category_translation_table} already exists. "
        "Stop and check it before writing."
    )

bronze_category_translation_df = (
    category_translation_df
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .withColumn("source_file_path", F.col("_metadata.file_path"))
)

(
    bronze_category_translation_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(category_translation_table)
)

category_translation_saved_count = (
    spark.table(category_translation_table).count()
)

print(
    f"Category translation Bronze rows: "
    f"{category_translation_saved_count:,}"
)
print(
    "Row counts match: "
    f"{category_translation_source_count == category_translation_saved_count}"
)

# COMMAND ----------

expected_counts = {
    "bronze_customers": 99_441,
    "bronze_orders": 99_441,
    "bronze_order_items": 112_650,
    "bronze_order_payments": 103_886,
    "bronze_products": 32_951,
    "bronze_sellers": 3_095,
    "bronze_order_reviews": 104_162,
    "bronze_geolocation": 1_000_163,
    "bronze_product_category_name_translation": 71,
}

audit_results = []

for table, expected_count in expected_counts.items():
    full_table_name = f"workspace.default.{table}"
    actual_count = spark.table(full_table_name).count()

    audit_results.append((
        table,
        expected_count,
        actual_count,
        expected_count == actual_count
    ))

audit_df = spark.createDataFrame(
    audit_results,
    ["table_name", "source_rows", "bronze_rows", "counts_match"]
)

display(audit_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Ingestion — Validation Summary
# MAGIC
# MAGIC - Loaded all 9 source CSV files into separate Bronze Delta tables.
# MAGIC - Added `ingestion_timestamp` and `source_file_path` metadata columns.
# MAGIC - Preserved source rows; no blanket deduplication was applied.
# MAGIC - Validated each Bronze table against its source row count.
# MAGIC - Final audit result: 9/9 tables passed; all source and Bronze row counts matched.
# MAGIC
# MAGIC ### Outcome
# MAGIC Initial Bronze batch ingestion and row-count validation are complete.

# COMMAND ----------

