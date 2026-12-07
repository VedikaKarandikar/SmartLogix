# Databricks notebook source
# MAGIC %md
# MAGIC # SmartLogix — Environment Validation
# MAGIC
# MAGIC Project: SmartLogix Logistics Data Platform
# MAGIC Phase: Project Setup
# MAGIC Purpose: Validate the Databricks environment before pipeline development.
# MAGIC
# MAGIC Environment:
# MAGIC - Databricks Free Edition
# MAGIC - PySpark
# MAGIC - Delta Lake
# MAGIC - Unity Catalog
# MAGIC
# MAGIC Author: Data Engineering Portfolio Project

# COMMAND ----------

print("SmartLogix Environment Check")
print("=" * 40)

print("Spark Version:", spark.version)
print("Python Version:")
import sys
print(sys.version)

print("Spark Session:", spark)

# COMMAND ----------

# Create a small test dataset
test_data = [
    (101, "Mumbai", 450.50),
    (102, "Pune", 320.00),
    (103, "Nagpur", 600.75),
    (104, "Surat", 280.25)
]

test_columns = ["shipment_id", "city", "freight_cost"]

test_df = spark.createDataFrame(test_data, test_columns)

display(test_df)

# COMMAND ----------

test_df.printSchema()

# COMMAND ----------

test_df.createOrReplaceTempView("shipment_test")

spark.sql("""
    SELECT
        city,
        COUNT(*) AS shipment_count,
        ROUND(AVG(freight_cost), 2) AS avg_freight_cost,
        SUM(freight_cost) AS total_freight_cost
    FROM shipment_test
    GROUP BY city
    ORDER BY total_freight_cost DESC
""").show()

# COMMAND ----------

from pyspark.sql.functions import col, when

transformed_df = (
    test_df
    .withColumn(
        "freight_category",
        when(col("freight_cost") >= 500, "High")
        .when(col("freight_cost") >= 300, "Medium")
        .otherwise("Low")
    )
)

display(transformed_df)

# COMMAND ----------

spark.sql("SHOW CATALOGS").show(truncate=False)

# COMMAND ----------

spark.sql("SELECT current_catalog(), current_schema()").show(truncate=False)

# COMMAND ----------

from datetime import datetime

environment_summary = {
    "project": "SmartLogix",
    "validation_time": str(datetime.now()),
    "spark_version": spark.version,
    "python_version": sys.version.split()[0],
    "dataframe_test": "PASSED",
    "schema_test": "PASSED",
    "sql_test": "PASSED",
    "transformation_test": "PASSED"
}

for key, value in environment_summary.items():
    print(f"{key}: {value}")

# COMMAND ----------

