# Databricks notebook source
silver_tables = [
    "silver_orders",
    "silver_customers",
    "silver_order_items",
    "silver_order_payments",
    "silver_order_reviews",
    "silver_products",
    "silver_sellers",
    "silver_product_category_name_translation",
]

for table_name in silver_tables:
    table = f"workspace.default.{table_name}"
    print(f"\n--- {table} ---")
    spark.table(table).printSchema()

# COMMAND ----------

from pyspark.sql import functions as F

target_table = "workspace.default.gold_fact_order_items"

if spark.catalog.tableExists(target_table):
raise RuntimeError(
f"{target_table} already exists. Stop and inspect it before writing."
)

items = spark.table("workspace.default.silver_order_items").alias("i")
orders = spark.table("workspace.default.silver_orders").alias("o")
customers = spark.table("workspace.default.silver_customers").alias("c")
products = spark.table("workspace.default.silver_products").alias("p")
sellers = spark.table("workspace.default.silver_sellers").alias("s")
translations = spark.table(
"workspace.default.silver_product_category_name_translation"
).alias("t")

gold_order_items = (
items
.join(orders, F.col("i.order_id") == F.col("o.order_id"), "left")
.join(customers, F.col("o.customer_id") == F.col("c.customer_id"), "left")
.join(products, F.col("i.product_id") == F.col("p.product_id"), "left")
.join(sellers, F.col("i.seller_id") == F.col("s.seller_id"), "left")
.join(
translations,
F.col("p.product_category_name") == F.col("t.product_category_name"),
"left"
)
.select(
F.col("i.order_id"),
F.col("i.order_item_id"),
F.col("o.customer_id"),
F.col("c.customer_unique_id"),
F.col("o.order_status"),
F.col("o.order_purchase_timestamp"),
F.col("o.order_delivered_customer_date"),
F.col("o.order_estimated_delivery_date"),
F.col("i.product_id"),
F.col("p.product_category_name"),
F.col("t.product_category_name_english"),
F.col("i.seller_id"),
F.col("s.seller_city").alias("seller_city"),
F.col("s.seller_state").alias("seller_state"),
F.col("i.shipping_limit_date"),
F.col("i.price").alias("item_price"),
F.col("i.freight_value"),
(F.col("i.price") + F.col("i.freight_value")).alias("item_total")
)
)

(
gold_order_items.write
.format("delta")
.mode("overwrite")
.saveAsTable(target_table)
)

print(f"Created {target_table}")
print(f"Rows: {spark.table(target_table).count():,}")

# COMMAND ----------

from pyspark.sql import functions as F

target_table = "workspace.default.gold_fact_order_items"

assert not spark.catalog.tableExists(target_table), (
    f"{target_table} already exists. Stop and inspect it before writing."
)

items = spark.table("workspace.default.silver_order_items").alias("i")
orders = spark.table("workspace.default.silver_orders").alias("o")
customers = spark.table("workspace.default.silver_customers").alias("c")
products = spark.table("workspace.default.silver_products").alias("p")
sellers = spark.table("workspace.default.silver_sellers").alias("s")
translations = spark.table(
    "workspace.default.silver_product_category_name_translation"
).alias("t")

gold_order_items = (
    items
    .join(orders, F.col("i.order_id") == F.col("o.order_id"), "left")
    .join(customers, F.col("o.customer_id") == F.col("c.customer_id"), "left")
    .join(products, F.col("i.product_id") == F.col("p.product_id"), "left")
    .join(sellers, F.col("i.seller_id") == F.col("s.seller_id"), "left")
    .join(
        translations,
        F.col("p.product_category_name") == F.col("t.product_category_name"),
        "left"
    )
    .select(
        F.col("i.order_id"),
        F.col("i.order_item_id"),
        F.col("o.customer_id"),
        F.col("c.customer_unique_id"),
        F.col("o.order_status"),
        F.col("o.order_purchase_timestamp"),
        F.col("o.order_delivered_customer_date"),
        F.col("o.order_estimated_delivery_date"),
        F.col("i.product_id"),
        F.col("p.product_category_name"),
        F.col("t.product_category_name_english"),
        F.col("i.seller_id"),
        F.col("s.seller_city").alias("seller_city"),
        F.col("s.seller_state").alias("seller_state"),
        F.col("i.shipping_limit_date"),
        F.col("i.price").alias("item_price"),
        F.col("i.freight_value"),
        (F.col("i.price") + F.col("i.freight_value")).alias("item_total")
    )
)

(
    gold_order_items.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(target_table)
)

print(f"Created {target_table}")
print(f"Rows: {spark.table(target_table).count():,}")

# COMMAND ----------

from pyspark.sql import functions as F

gold_items = spark.table("workspace.default.gold_fact_order_items")

display(
    gold_items.agg(
        F.count(
            F.when(
                F.col("order_id").isNull()
                | F.col("order_item_id").isNull(),
                1
            )
        ).alias("null_key_rows"),
        F.countDistinct("order_id", "order_item_id").alias("distinct_key_pairs"),
        F.count("*").alias("total_rows")
    )
)

# COMMAND ----------

from pyspark.sql import functions as F

target_table = "workspace.default.gold_fact_orders"

assert not spark.catalog.tableExists(target_table), (
    f"{target_table} already exists. Stop and inspect it before writing."
)

orders = spark.table("workspace.default.silver_orders").alias("o")
customers = spark.table("workspace.default.silver_customers").alias("c")
payments = spark.table("workspace.default.silver_order_payments")
reviews = spark.table("workspace.default.silver_order_reviews")

payments_by_order = (
    payments
    .groupBy("order_id")
    .agg(
        F.sum("payment_value").alias("total_payment_value"),
        F.count("*").alias("payment_record_count"),
        F.max("payment_installments").alias("max_payment_installments")
    )
    .alias("p")
)

reviews_by_order = (
    reviews
    .groupBy("order_id")
    .agg(
        F.avg("review_score").alias("average_review_score"),
        F.count("review_score").alias("review_score_count"),
        F.max("review_creation_date").alias("latest_review_date")
    )
    .alias("r")
)

gold_orders = (
    orders
    .join(customers, F.col("o.customer_id") == F.col("c.customer_id"), "left")
    .join(payments_by_order, F.col("o.order_id") == F.col("p.order_id"), "left")
    .join(reviews_by_order, F.col("o.order_id") == F.col("r.order_id"), "left")
    .select(
        F.col("o.order_id"),
        F.col("o.customer_id"),
        F.col("c.customer_unique_id"),
        F.col("o.order_status"),
        F.col("o.order_purchase_timestamp"),
        F.col("o.order_approved_at"),
        F.col("o.order_delivered_carrier_date"),
        F.col("o.order_delivered_customer_date"),
        F.col("o.order_estimated_delivery_date"),
        F.col("p.total_payment_value"),
        F.col("p.payment_record_count"),
        F.col("p.max_payment_installments"),
        F.col("r.average_review_score"),
        F.col("r.review_score_count"),
        F.col("r.latest_review_date")
    )
)

(
    gold_orders.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(target_table)
)

print(f"Created {target_table}")
print(f"Rows: {spark.table(target_table).count():,}")

# COMMAND ----------

from pyspark.sql import functions as F

gold_orders = spark.table("workspace.default.gold_fact_orders")

display(
    gold_orders.agg(
        F.count(
            F.when(
                F.col("order_id").isNull()
                | (F.trim(F.col("order_id")) == ""),
                1
            )
        ).alias("null_or_blank_order_ids"),
        F.countDistinct("order_id").alias("distinct_order_ids"),
        F.count("*").alias("total_rows")
    )
)

# COMMAND ----------

from pyspark.sql import functions as F

source_table = "workspace.default.gold_fact_order_items"
target_table = "workspace.default.gold_product_performance"

assert not spark.catalog.tableExists(target_table), (
    f"{target_table} already exists. Stop and inspect it before writing."
)

items = spark.table(source_table)

product_performance = (
    items
    .groupBy(
        "product_id",
        "product_category_name",
        "product_category_name_english"
    )
    .agg(
        F.count("*").alias("items_sold"),
        F.countDistinct("order_id").alias("orders_containing_product"),
        F.countDistinct("seller_id").alias("seller_count"),
        F.sum("item_price").alias("gross_item_revenue"),
        F.sum("freight_value").alias("total_freight_value"),
        F.sum("item_total").alias("gross_item_total"),
        F.avg("item_price").alias("average_item_price")
    )
)

(
    product_performance.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(target_table)
)

print(f"Created {target_table}")
print(f"Rows: {spark.table(target_table).count():,}")

# COMMAND ----------

from pyspark.sql import functions as F

product_totals = spark.table("workspace.default.gold_product_performance").agg(
    F.sum("items_sold").alias("items_sold_total"),
    F.sum("gross_item_revenue").alias("gross_item_revenue_total"),
    F.sum("total_freight_value").alias("freight_total"),
    F.sum("gross_item_total").alias("gross_item_total_sum")
)

item_totals = spark.table("workspace.default.gold_fact_order_items").agg(
    F.count("*").alias("fact_item_rows"),
    F.sum("item_price").alias("fact_item_revenue"),
    F.sum("freight_value").alias("fact_freight_total"),
    F.sum("item_total").alias("fact_item_total")
)

display(product_totals.crossJoin(item_totals))

# COMMAND ----------

from pyspark.sql import functions as F

source_table = "workspace.default.gold_fact_order_items"
target_table = "workspace.default.gold_category_performance"

assert not spark.catalog.tableExists(target_table), (
    f"{target_table} already exists. Stop and inspect it before writing."
)

items = spark.table(source_table)

category_performance = (
    items
    .groupBy(
        "product_category_name",
        "product_category_name_english"
    )
    .agg(
        F.count("*").alias("items_sold"),
        F.countDistinct("order_id").alias("orders_containing_category"),
        F.countDistinct("product_id").alias("product_count"),
        F.countDistinct("seller_id").alias("seller_count"),
        F.round(F.sum("item_price"), 2).alias("gross_item_revenue"),
        F.round(F.sum("freight_value"), 2).alias("total_freight_value"),
        F.round(F.sum("item_total"), 2).alias("gross_item_total"),
        F.round(F.avg("item_price"), 2).alias("average_item_price")
    )
)

(
    category_performance.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(target_table)
)

print(f"Created {target_table}")
print(f"Rows: {spark.table(target_table).count():,}")

# COMMAND ----------

from pyspark.sql import functions as F

product_totals = (
    spark.table("workspace.default.gold_product_performance")
    .agg(
        F.sum("items_sold").alias("product_items_sold"),
        F.round(F.sum("gross_item_revenue"), 2).alias("product_revenue"),
        F.round(F.sum("total_freight_value"), 2).alias("product_freight"),
        F.round(F.sum("gross_item_total"), 2).alias("product_item_total")
    )
)

category_totals = (
    spark.table("workspace.default.gold_category_performance")
    .agg(
        F.sum("items_sold").alias("category_items_sold"),
        F.round(F.sum("gross_item_revenue"), 2).alias("category_revenue"),
        F.round(F.sum("total_freight_value"), 2).alias("category_freight"),
        F.round(F.sum("gross_item_total"), 2).alias("category_item_total")
    )
)

display(product_totals.crossJoin(category_totals))

# COMMAND ----------

from pyspark.sql import functions as F

source_table = "workspace.default.gold_fact_order_items"
target_table = "workspace.default.gold_seller_performance"

assert not spark.catalog.tableExists(target_table), (
    f"{target_table} already exists. Stop and inspect it before writing."
)

items = spark.table(source_table)

seller_performance = (
    items
    .groupBy("seller_id", "seller_city", "seller_state")
    .agg(
        F.count("*").alias("items_sold"),
        F.countDistinct("order_id").alias("orders_with_seller"),
        F.countDistinct("product_id").alias("distinct_products_sold"),
        F.round(F.sum("item_price"), 2).alias("gross_item_revenue"),
        F.round(F.sum("freight_value"), 2).alias("total_freight_value"),
        F.round(F.sum("item_total"), 2).alias("gross_item_total"),
        F.round(F.avg("item_price"), 2).alias("average_item_price")
    )
)

(
    seller_performance.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(target_table)
)

print(f"Created {target_table}")
print(f"Rows: {spark.table(target_table).count():,}")

# COMMAND ----------

from pyspark.sql import functions as F

seller_totals = (
    spark.table("workspace.default.gold_seller_performance")
    .agg(
        F.sum("items_sold").alias("seller_items_sold"),
        F.round(F.sum("gross_item_revenue"), 2).alias("seller_revenue"),
        F.round(F.sum("total_freight_value"), 2).alias("seller_freight"),
        F.round(F.sum("gross_item_total"), 2).alias("seller_item_total")
    )
)

fact_totals = (
    spark.table("workspace.default.gold_fact_order_items")
    .agg(
        F.count("*").alias("fact_item_rows"),
        F.round(F.sum("item_price"), 2).alias("fact_revenue"),
        F.round(F.sum("freight_value"), 2).alias("fact_freight"),
        F.round(F.sum("item_total"), 2).alias("fact_item_total")
    )
)

display(seller_totals.crossJoin(fact_totals))

# COMMAND ----------

def save_delta_table(df, target_table):
    if spark.catalog.tableExists(target_table):
        raise RuntimeError(
            f"{target_table} already exists. Inspect it before replacing it."
        )

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(target_table)
    )

    saved_df = spark.table(target_table)
    print(f"Created {target_table}")
    print(f"Rows: {saved_df.count():,}")

# COMMAND ----------

from pyspark.sql import functions as F

items = spark.table("workspace.default.gold_fact_order_items")

daily_sales = (
    items
    .withColumn("purchase_date", F.to_date("order_purchase_timestamp"))
    .groupBy("purchase_date")
    .agg(
        F.count("*").alias("items_sold"),
        F.countDistinct("order_id").alias("orders_placed"),
        F.countDistinct("customer_id").alias("customers_ordering"),
        F.round(F.sum("item_price"), 2).alias("gross_item_revenue"),
        F.round(F.sum("freight_value"), 2).alias("total_freight_value"),
        F.round(F.sum("item_total"), 2).alias("gross_item_total"),
        F.round(F.avg("item_price"), 2).alias("average_item_price")
    )
)

save_delta_table(
    daily_sales,
    "workspace.default.gold_daily_sales"
)

# COMMAND ----------

from pyspark.sql import functions as F

def compare_totals(left_table, right_table, measures):
    left = spark.table(left_table).agg(
        *[F.round(F.sum(col), 2).alias(col) for col in measures]
    )
    right = spark.table(right_table).agg(
        *[F.round(F.sum(col), 2).alias(col) for col in measures]
    )

    display(left.crossJoin(right))

compare_totals(
    "workspace.default.gold_daily_sales",
    "workspace.default.gold_fact_order_items",
    ["items_sold", "gross_item_revenue", "total_freight_value", "gross_item_total"]
)

# COMMAND ----------

