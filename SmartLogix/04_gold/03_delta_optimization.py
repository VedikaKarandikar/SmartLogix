# Databricks notebook source
# MAGIC %sql
# MAGIC OPTIMIZE workspace.gold.fact_deliveries
# MAGIC ZORDER BY (customer_sk, primary_seller_id, order_purchase_timestamp);
# MAGIC
# MAGIC OPTIMIZE workspace.gold.fact_route_performance
# MAGIC ZORDER BY (route);
# MAGIC
# MAGIC OPTIMIZE workspace.gold.dim_customers
# MAGIC ZORDER BY (customer_state);

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE workspace.gold.fact_deliveries;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Remove stale files older than the default 7-day retention window (168 hours)
# MAGIC VACUUM workspace.gold.fact_deliveries RETAIN 168 HOURS;
# MAGIC VACUUM workspace.gold.fact_route_performance RETAIN 168 HOURS;
# MAGIC VACUUM workspace.gold.dim_customers RETAIN 168 HOURS;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY workspace.gold.fact_deliveries;

# COMMAND ----------

