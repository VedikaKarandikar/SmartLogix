# Databricks notebook source
# Databricks notebook source
# MAGIC %md
# MAGIC # SmartLogix — Gold Fact Tables & Business KPIs
# MAGIC - `workspace.gold.fact_deliveries`
# MAGIC - `workspace.gold.fact_route_performance`
# MAGIC - `workspace.gold.fact_seller_performance`

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

SILVER = "workspace.silver"
GOLD = "workspace.gold"

# COMMAND ----------

# 1. FACT_DELIVERIES (Order-Level Grain)
items_agg = (
    spark.table(f"{SILVER}.order_items")
    .groupBy("order_id")
    .agg(
        F.count("order_item_id").alias("item_count"),
        F.round(F.sum("price"), 2).alias("total_item_value"),
        F.round(F.sum("freight_value"), 2).alias("total_freight_value"),
        F.first("seller_id", ignorenulls=True).alias("primary_seller_id")
    )
)

payments_agg = (
    spark.table(f"{SILVER}.order_payments")
    .groupBy("order_id")
    .agg(
        F.round(F.sum("payment_value"), 2).alias("total_payment_value"),
        F.first("payment_type", ignorenulls=True).alias("primary_payment_type")
    )
)

reviews_agg = (
    spark.table(f"{SILVER}.order_reviews")
    .groupBy("order_id")
    .agg(F.round(F.avg("review_score"), 2).alias("avg_review_score"))
)

dim_cust_current = (
    spark.table(f"{GOLD}.dim_customers")
    .filter(F.col("is_current") == True)
    .select("customer_id", "customer_sk", "customer_city", "customer_state")
)

fact_deliveries_df = (
    spark.table(f"{SILVER}.orders")
    .join(dim_cust_current, on="customer_id", how="left")
    .join(items_agg, on="order_id", how="left")
    .join(payments_agg, on="order_id", how="left")
    .join(reviews_agg, on="order_id", how="left")
    .withColumn(
        "actual_delivery_days",
        F.datediff(F.col("order_delivered_customer_date"), F.col("order_purchase_timestamp"))
    )
    .withColumn(
        "estimated_delivery_days",
        F.datediff(F.col("order_estimated_delivery_date"), F.col("order_purchase_timestamp"))
    )
    .withColumn(
        "delivery_sla_status",
        F.when(F.col("order_status") != "delivered", F.col("order_status"))
         .when(F.col("delivery_delay_days") > 5, "Severely Delayed (>5d)")
         .when(F.col("delivery_delay_days") > 0, "Delayed (1-5d)")
         .otherwise("On Time")
    )
    .select(
        "order_id",
        "customer_sk",
        "customer_id",
        "primary_seller_id",
        "customer_city",
        "customer_state",
        "order_status",
        "order_purchase_timestamp",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
        "actual_delivery_days",
        "estimated_delivery_days",
        "delivery_delay_days",
        "is_delayed",
        "delivery_sla_status",
        "item_count",
        "total_item_value",
        "total_freight_value",
        "total_payment_value",
        "primary_payment_type",
        "avg_review_score"
    )
    .withColumn("gold_updated_at", F.current_timestamp())
)

fact_deliveries_df.write.format("delta").mode("overwrite").saveAsTable(f"{GOLD}.fact_deliveries")
print(f"BUILT {GOLD}.fact_deliveries | rows={spark.table(f'{GOLD}.fact_deliveries').count():,}")

# COMMAND ----------

# 2. FACT_ROUTE_PERFORMANCE (Origin Seller State -> Destination Customer State)
sellers_dim = spark.table(f"{GOLD}.dim_sellers").select(
    F.col("seller_id").alias("primary_seller_id"),
    "seller_state"
)

route_base = (
    spark.table(f"{GOLD}.fact_deliveries")
    .filter(F.col("order_status") == "delivered")
    .join(F.broadcast(sellers_dim), on="primary_seller_id", how="inner")
    .withColumn("route", F.concat_ws(" -> ", F.col("seller_state"), F.col("customer_state")))
    .groupBy("route", "seller_state", "customer_state")
    .agg(
        F.count("order_id").alias("total_deliveries"),
        F.sum(F.when(F.col("is_delayed") == True, 1).otherwise(0)).alias("delayed_deliveries"),
        F.round(F.avg("actual_delivery_days"), 2).alias("avg_delivery_days"),
        F.round(F.avg("total_freight_value"), 2).alias("avg_freight_cost"),
        F.round(F.avg("avg_review_score"), 2).alias("avg_review_score")
    )
    .withColumn(
        "delay_rate_pct",
        F.round((F.col("delayed_deliveries") / F.col("total_deliveries")) * 100, 2)
    )
)

# Rank routes with >= 50 deliveries by highest delay rate using Window function
route_window = Window.orderBy(F.desc("delay_rate_pct"), F.desc("total_deliveries"))

fact_route_df = (
    route_base
    .withColumn(
        "delay_risk_rank",
        F.when(F.col("total_deliveries") >= 50, F.dense_rank().over(route_window))
         .otherwise(F.lit(None))
    )
    .withColumn("gold_updated_at", F.current_timestamp())
)

fact_route_df.write.format("delta").mode("overwrite").saveAsTable(f"{GOLD}.fact_route_performance")
print(f"BUILT {GOLD}.fact_route_performance | rows={spark.table(f'{GOLD}.fact_route_performance').count():,}")

display(
    spark.table(f"{GOLD}.fact_route_performance")
    .filter(F.col("delay_risk_rank").isNotNull())
    .orderBy("delay_risk_rank")
    .limit(10)
)

# COMMAND ----------

# 3. FACT_SELLER_PERFORMANCE (Fulfillment Partner Scorecard)
seller_perf_base = (
    spark.table(f"{GOLD}.fact_deliveries")
    .filter(F.col("order_status") == "delivered")
    .groupBy("primary_seller_id")
    .agg(
        F.count("order_id").alias("total_orders"),
        F.sum(F.when(F.col("is_delayed") == False, 1).otherwise(0)).alias("on_time_orders"),
        F.round(F.avg("actual_delivery_days"), 2).alias("avg_delivery_days"),
        F.round(F.sum("total_item_value"), 2).alias("total_gmv"),
        F.round(F.avg("avg_review_score"), 2).alias("avg_review_score")
    )
    .withColumn(
        "on_time_rate_pct",
        F.round((F.col("on_time_orders") / F.col("total_orders")) * 100, 2)
    )
)

seller_window = Window.orderBy(F.desc("on_time_rate_pct"), F.desc("total_orders"))

fact_seller_df = (
    seller_perf_base
    .withColumn(
        "performance_rank",
        F.when(F.col("total_orders") >= 50, F.dense_rank().over(seller_window))
         .otherwise(F.lit(None))
    )
    .withColumn("gold_updated_at", F.current_timestamp())
)

fact_seller_df.write.format("delta").mode("overwrite").saveAsTable(f"{GOLD}.fact_seller_performance")
print(f"BUILT {GOLD}.fact_seller_performance | rows={spark.table(f'{GOLD}.fact_seller_performance').count():,}")

# COMMAND ----------

