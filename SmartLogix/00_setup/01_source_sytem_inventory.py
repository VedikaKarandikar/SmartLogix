# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC # SmartLogix — Source System Inventory
# MAGIC
# MAGIC ## Purpose
# MAGIC Document the data sources used by SmartLogix and define
# MAGIC the ingestion approach for each source.
# MAGIC
# MAGIC ## Data Source Types
# MAGIC - Historical batch datasets
# MAGIC - Incremental file ingestion
# MAGIC - Simulated event streams
# MAGIC - External API data
# MAGIC
# MAGIC ## Design Principles
# MAGIC - Preserve raw source data.
# MAGIC - Track ingestion metadata.
# MAGIC - Validate data before downstream processing.
# MAGIC - Make ingestion repeatable.
# MAGIC - Avoid duplicate processing.
# MAGIC - Separate source ingestion from transformation logic.
# MAGIC

# COMMAND ----------

source_inventory = [
    (
        "SRC_001",
        "Olist Orders",
        "CSV",
        "Historical batch",
        "Order lifecycle and timestamps",
        "COPY INTO / batch ingestion",
        "Bronze",
        "High"
    ),
    (
        "SRC_002",
        "Olist Order Items",
        "CSV",
        "Historical batch",
        "Products associated with each order",
        "COPY INTO / batch ingestion",
        "Bronze",
        "High"
    ),
    (
        "SRC_003",
        "Olist Customers",
        "CSV",
        "Historical batch",
        "Customer identifiers and locations",
        "COPY INTO / batch ingestion",
        "Bronze",
        "High"
    ),
    (
        "SRC_004",
        "Olist Products",
        "CSV",
        "Historical batch",
        "Product attributes and categories",
        "COPY INTO / batch ingestion",
        "Bronze",
        "Medium"
    ),
    (
        "SRC_005",
        "Olist Sellers",
        "CSV",
        "Historical batch",
        "Seller identifiers and locations",
        "COPY INTO / batch ingestion",
        "Bronze",
        "Medium"
    ),
    (
        "SRC_006",
        "Olist Payments",
        "CSV",
        "Historical batch",
        "Payment type and transaction amounts",
        "COPY INTO / batch ingestion",
        "Bronze",
        "High"
    ),
    (
        "SRC_007",
        "Olist Reviews",
        "CSV",
        "Historical batch",
        "Customer reviews and ratings",
        "COPY INTO / batch ingestion",
        "Bronze",
        "Medium"
    ),
    (
        "SRC_008",
        "Olist Geolocation",
        "CSV",
        "Historical batch",
        "Geographical coordinates",
        "COPY INTO / batch ingestion",
        "Bronze",
        "Medium"
    ),
    (
        "SRC_009",
        "Category Translation",
        "CSV",
        "Historical batch",
        "Product category translation",
        "COPY INTO / batch ingestion",
        "Bronze",
        "Low"
    ),
    (
        "SRC_010",
        "Vehicle GPS",
        "JSON",
        "Simulated streaming",
        "Vehicle location and movement events",
        "Auto Loader",
        "Bronze",
        "High"
    ),
    (
        "SRC_011",
        "Weather Data",
        "JSON",
        "API / periodic ingestion",
        "Weather conditions and environmental information",
        "REST API / incremental files",
        "Bronze",
        "Medium"
    ),
    (
        "SRC_012",
        "Warehouse Inventory",
        "JSON",
        "Simulated incremental",
        "Stock levels and inventory movements",
        "Auto Loader / incremental ingestion",
        "Bronze",
        "High"
    )
]

inventory_columns = [
    "source_id",
    "source_name",
    "data_format",
    "source_type",
    "business_description",
    "ingestion_method",
    "target_layer",
    "business_priority"
]

inventory_df = spark.createDataFrame(
    source_inventory,
    inventory_columns
)

display(inventory_df)

# COMMAND ----------

# Validate source inventory

print("Total sources:", inventory_df.count())

print("Source types:")
inventory_df.groupBy("source_type").count().show()

print("Ingestion methods:")
inventory_df.groupBy("ingestion_method").count().show()

print("Source inventory schema:")
inventory_df.printSchema()

# COMMAND ----------

# Check for duplicate source IDs
duplicate_source_ids = (
    inventory_df
    .groupBy("source_id")
    .count()
    .filter("count > 1")
)

if duplicate_source_ids.count() == 0:
    print("PASS: Source IDs are unique")
else:
    print("FAIL: Duplicate source IDs found")

# Check for missing metadata
required_columns = [
    "source_id",
    "source_name",
    "data_format",
    "source_type",
    "ingestion_method",
    "target_layer"
]

for column_name in required_columns:
    missing_count = (
        inventory_df
        .filter(f"{column_name} IS NULL")
        .count()
    )
    print(f"{column_name}: {missing_count} missing values")

# COMMAND ----------

