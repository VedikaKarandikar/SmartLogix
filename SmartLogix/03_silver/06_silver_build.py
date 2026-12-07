# Databricks notebook source
from pyspark.sql import functions as F

source_table = "workspace.default.bronze_customers"
target_table = "workspace.default.silver_customers"

if spark.catalog.tableExists(target_table):
    raise RuntimeError(
        f"{target_table} already exists. Stop and inspect it before writing."
    )

customers_bronze = spark.table(source_table)

customers_silver = (
    customers_bronze
    .withColumn("customer_id", F.trim(F.col("customer_id")))
    .withColumn("customer_unique_id", F.trim(F.col("customer_unique_id")))
    .withColumn("customer_city", F.trim(F.col("customer_city")))
    .withColumn("customer_state", F.trim(F.col("customer_state")))
)

(
    customers_silver.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(target_table)
)

print(f"Created {target_table}")

# COMMAND ----------

from pyspark.sql import functions as F

source_table = "workspace.default.bronze_orders"
target_table = "workspace.default.silver_orders"

if spark.catalog.tableExists(target_table):
    raise RuntimeError(
        f"{target_table} already exists. Stop and inspect it before writing."
    )

orders_bronze = spark.table(source_table)

orders_silver = (
    orders_bronze
    .withColumn("order_id", F.trim(F.col("order_id")))
    .withColumn("customer_id", F.trim(F.col("customer_id")))
    .withColumn("order_status", F.trim(F.col("order_status")))
)

(
    orders_silver.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(target_table)
)

print(f"Created {target_table}")
print(f"Rows: {spark.table(target_table).count():,}")

# COMMAND ----------

from pyspark.sql import functions as F

orders = spark.table("workspace.default.silver_orders")

key_check = orders.agg(
    F.count(F.when(F.col("order_id").isNull() | (F.trim(F.col("order_id")) == ""), 1))
        .alias("null_or_blank_order_ids"),
    F.countDistinct("order_id").alias("distinct_order_ids"),
    F.count("*").alias("total_rows")
)

display(key_check)

# COMMAND ----------

from pyspark.sql import functions as F

source_table = "workspace.default.bronze_order_items"
target_table = "workspace.default.silver_order_items"

if spark.catalog.tableExists(target_table):
    raise RuntimeError(
        f"{target_table} already exists. Stop and inspect it before writing."
    )

items_bronze = spark.table(source_table)

items_silver = (
    items_bronze
    .withColumn("order_id", F.trim(F.col("order_id")))
)

(
    items_silver.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(target_table)
)

print(f"Created {target_table}")
print(f"Rows: {spark.table(target_table).count():,}")

# COMMAND ----------

from pyspark.sql import functions as F

items = spark.table("workspace.default.silver_order_items")

key_check = items.agg(
    F.count(
        F.when(
            F.col("order_id").isNull()
            | (F.trim(F.col("order_id")) == "")
            | F.col("order_item_id").isNull(),
            1
        )
    ).alias("null_or_blank_key_rows"),
    F.countDistinct("order_id", "order_item_id").alias("distinct_key_pairs"),
    F.count("*").alias("total_rows")
)

display(key_check)

# COMMAND ----------

from pyspark.sql import functions as F

source_table = "workspace.default.bronze_order_payments"
target_table = "workspace.default.silver_order_payments"

if spark.catalog.tableExists(target_table):
    raise RuntimeError(
        f"{target_table} already exists. Stop and inspect it before writing."
    )

payments_bronze = spark.table(source_table)

payments_silver = (
    payments_bronze
    .withColumn("order_id", F.trim(F.col("order_id")))
)

(
    payments_silver.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(target_table)
)

print(f"Created {target_table}")
print(f"Rows: {spark.table(target_table).count():,}")

# COMMAND ----------

from pyspark.sql import functions as F

payments = spark.table("workspace.default.silver_order_payments")

key_check = payments.agg(
    F.count(
        F.when(
            F.col("order_id").isNull()
            | (F.trim(F.col("order_id")) == "")
            | F.col("payment_sequential").isNull(),
            1
        )
    ).alias("null_or_blank_key_rows"),
    F.countDistinct("order_id", "payment_sequential").alias("distinct_key_pairs"),
    F.count("*").alias("total_rows")
)

display(key_check)

# COMMAND ----------

from pyspark.sql import functions as F

source_table = "workspace.default.bronze_products"
target_table = "workspace.default.silver_products"

if spark.catalog.tableExists(target_table):
    raise RuntimeError(
        f"{target_table} already exists. Stop and inspect it before writing."
    )

products_bronze = spark.table(source_table)

products_silver = (
    products_bronze
    .withColumn("product_id", F.trim(F.col("product_id")))
    .withColumn(
        "product_category_name",
        F.trim(F.col("product_category_name"))
    )
)

(
    products_silver.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(target_table)
)

print(f"Created {target_table}")
print(f"Rows: {spark.table(target_table).count():,}")

# COMMAND ----------

from pyspark.sql import functions as F

products = spark.table("workspace.default.silver_products")

key_check = products.agg(
    F.count(
        F.when(
            F.col("product_id").isNull()
            | (F.trim(F.col("product_id")) == ""),
            1
        )
    ).alias("null_or_blank_product_ids"),
    F.countDistinct("product_id").alias("distinct_product_ids"),
    F.count("*").alias("total_rows")
)

display(key_check)

# COMMAND ----------

from pyspark.sql import functions as F

source_table = "workspace.default.bronze_sellers"
target_table = "workspace.default.silver_sellers"

if spark.catalog.tableExists(target_table):
    raise RuntimeError(
        f"{target_table} already exists. Stop and inspect it before writing."
    )

sellers_bronze = spark.table(source_table)

sellers_silver = (
    sellers_bronze
    .withColumn("seller_id", F.trim(F.col("seller_id")))
    .withColumn("seller_city", F.trim(F.col("seller_city")))
    .withColumn("seller_state", F.trim(F.col("seller_state")))
)

(
    sellers_silver.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(target_table)
)

print(f"Created {target_table}")
print(f"Rows: {spark.table(target_table).count():,}")

# COMMAND ----------

from pyspark.sql import functions as F

sellers = spark.table("workspace.default.silver_sellers")

display(
    sellers.agg(
        F.count(
            F.when(
                F.col("seller_id").isNull()
                | (F.trim(F.col("seller_id")) == ""),
                1
            )
        ).alias("null_or_blank_seller_ids"),
        F.countDistinct("seller_id").alias("distinct_seller_ids"),
        F.count("*").alias("total_rows")
    )
)

# COMMAND ----------

from pyspark.sql import functions as F

source_table = "workspace.default.bronze_order_reviews"
target_table = "workspace.default.silver_order_reviews"

if spark.catalog.tableExists(target_table):
    raise RuntimeError(
        f"{target_table} already exists. Stop and inspect it before writing."
    )

reviews_bronze = spark.table(source_table)

reviews_silver = (
    reviews_bronze
    .withColumn("review_id", F.trim(F.col("review_id")))
    .withColumn("order_id", F.trim(F.col("order_id")))
    .withColumn("review_score", F.col("review_score").cast("int"))
    .withColumn(
        "review_creation_date",
        F.to_timestamp("review_creation_date")
    )
    .withColumn(
        "review_answer_timestamp",
        F.to_timestamp("review_answer_timestamp")
    )
)

(
    reviews_silver.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(target_table)
)

print(f"Created {target_table}")
print(f"Rows: {spark.table(target_table).count():,}")

# COMMAND ----------

from pyspark.sql import functions as F

reviews = spark.table("workspace.default.silver_order_reviews")

checks = reviews.agg(
    F.count(
        F.when(
            F.col("review_id").isNull()
            | (F.trim(F.col("review_id")) == ""),
            1
        )
    ).alias("null_or_blank_review_ids"),
    F.countDistinct("review_id").alias("distinct_review_ids"),
    F.count("*").alias("total_rows"),
    F.count(F.when(F.col("review_score").isNull(), 1))
        .alias("null_review_scores"),
    F.count(F.when(F.col("review_creation_date").isNull(), 1))
        .alias("null_review_creation_dates"),
    F.count(F.when(F.col("review_answer_timestamp").isNull(), 1))
        .alias("null_review_answer_timestamps")
)

display(checks)

# COMMAND ----------

from pyspark.sql import functions as F

source_table = "workspace.default.bronze_geolocation"
target_table = "workspace.default.silver_geolocation"

if spark.catalog.tableExists(target_table):
    raise RuntimeError(
        f"{target_table} already exists. Stop and inspect it before writing."
    )

geo_bronze = spark.table(source_table)

geo_silver = (
    geo_bronze
    .withColumn("geolocation_city", F.trim(F.col("geolocation_city")))
    .withColumn("geolocation_state", F.trim(F.col("geolocation_state")))
)

(
    geo_silver.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(target_table)
)

print(f"Created {target_table}")
print(f"Rows: {spark.table(target_table).count():,}")

# COMMAND ----------

from pyspark.sql import functions as F

source_table = "workspace.default.bronze_product_category_name_translation"
target_table = "workspace.default.silver_product_category_name_translation"

if spark.catalog.tableExists(target_table):
    raise RuntimeError(
        f"{target_table} already exists. Stop and inspect it before writing."
    )

translation_bronze = spark.table(source_table)

translation_silver = (
    translation_bronze
    .withColumn(
        "product_category_name",
        F.trim(F.col("product_category_name"))
    )
    .withColumn(
        "product_category_name_english",
        F.trim(F.col("product_category_name_english"))
    )
)

(
    translation_silver.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(target_table)
)

print(f"Created {target_table}")
print(f"Rows: {spark.table(target_table).count():,}")

# COMMAND ----------

from pyspark.sql import functions as F

translations = spark.table(
    "workspace.default.silver_product_category_name_translation"
)

display(
    translations.agg(
        F.count(
            F.when(
                F.col("product_category_name").isNull()
                | (F.trim(F.col("product_category_name")) == ""),
                1
            )
        ).alias("null_or_blank_category_names"),
        F.countDistinct("product_category_name").alias("distinct_category_names"),
        F.count("*").alias("total_rows")
    )
)

# COMMAND ----------

tables = [
    "customers",
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
    "products",
    "sellers",
    "geolocation",
    "product_category_name_translation",
]

for name in tables:
    bronze_table = f"workspace.default.bronze_{name}"
    silver_table = f"workspace.default.silver_{name}"

    bronze_count = spark.table(bronze_table).count()
    silver_count = spark.table(silver_table).count()

    status = "MATCH" if bronze_count == silver_count else "REVIEW"
    print(
        f"{name}: Bronze={bronze_count:,} | "
        f"Silver={silver_count:,} | {status}"
    )

# COMMAND ----------

