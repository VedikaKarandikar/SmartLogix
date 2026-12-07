# Databricks notebook source
# MAGIC %sql
# MAGIC -- Create the masking function in Unity Catalog
# MAGIC CREATE OR REPLACE FUNCTION workspace.gold.mask_customer_id(customer_id STRING)
# MAGIC RETURN CASE
# MAGIC   WHEN is_account_group_member('data_engineers') THEN customer_id
# MAGIC   ELSE CONCAT('****-****-', RIGHT(customer_id, 4))
# MAGIC END;
# MAGIC
# MAGIC -- Attach the mask to your Gold dimension table
# MAGIC ALTER TABLE workspace.gold.dim_customers
# MAGIC ALTER COLUMN customer_unique_id
# MAGIC SET MASK workspace.gold.mask_customer_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create the row filter function
# MAGIC CREATE OR REPLACE FUNCTION workspace.gold.filter_customer_state(customer_state STRING)
# MAGIC RETURN IF(
# MAGIC   is_account_group_member('data_engineers'),
# MAGIC   true,
# MAGIC   customer_state IN ('SP', 'RJ')
# MAGIC );
# MAGIC
# MAGIC -- Attach the row filter to your Gold dimension table
# MAGIC ALTER TABLE workspace.gold.dim_customers
# MAGIC SET ROW FILTER workspace.gold.filter_customer_state ON (customer_state);

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Check masked IDs and filtered states
# MAGIC SELECT customer_unique_id, customer_city, customer_state
# MAGIC FROM workspace.gold.dim_customers
# MAGIC LIMIT 10;
# MAGIC
# MAGIC -- Verify the policies are registered in Unity Catalog metadata
# MAGIC DESCRIBE EXTENDED workspace.gold.dim_customers;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT customer_unique_id, customer_city, customer_state
# MAGIC FROM workspace.gold.dim_customers
# MAGIC LIMIT 10;

# COMMAND ----------

