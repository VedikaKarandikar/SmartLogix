# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC # SmartLogix — Data Dictionary & Relationship Design
# MAGIC
# MAGIC ## Purpose
# MAGIC Document the business meaning, grain, keys, and relationships
# MAGIC of our source datasets before ingestion and transformation.
# MAGIC
# MAGIC ## Scope
# MAGIC - Dataset grain identification
# MAGIC - Key identification
# MAGIC - Relationship mapping
# MAGIC - Source limitations
# MAGIC - Bronze ingestion design decisions
# MAGIC
# MAGIC ## Design principles
# MAGIC - Preserve source data in Bronze.
# MAGIC - Do not assume uniqueness without validation.
# MAGIC - Do not discard data based on profiling alone.
# MAGIC - Document anomalies and unresolved assumptions.
# MAGIC - Separate source ingestion from business transformation.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC %md
# MAGIC # 1. Dataset Grain and Candidate Keys
# MAGIC
# MAGIC Grain defines exactly what one row represents in a dataset.
# MAGIC
# MAGIC | Dataset | Intended Grain | Candidate Key | Notes |
# MAGIC |---|---|---|---|
# MAGIC | Orders | One row per order | order_id | Each order represents a purchase transaction |
# MAGIC | Customers | One row per customer record | customer_id | Customer records may use a unique customer identifier |
# MAGIC | Order Items | One row per item within an order | order_id + order_item_id | An order can contain multiple items |
# MAGIC | Payments | One row per payment sequence within an order | order_id + payment_sequential | Orders may have multiple payment records |
# MAGIC | Reviews | One row per review record | review_id | Non-unique IDs observed during profiling |
# MAGIC | Products | One row per product | product_id | Product catalogue information |
# MAGIC | Sellers | One row per seller | seller_id | Seller information |
# MAGIC | Geolocation | One row per geolocation record | No confirmed key | ZIP prefixes may have multiple location records |
# MAGIC | Category Translation | One row per source product category | product_category_name | Translation lookup table |
# MAGIC
# MAGIC ## Why grain matters
# MAGIC
# MAGIC Understanding the grain of each dataset helps prevent unintended row multiplication during joins and ensures that business metrics are calculated at the correct level.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC %md
# MAGIC # 2. Source Dataset Relationships
# MAGIC
# MAGIC This section documents the expected relationships between the Olist datasets.
# MAGIC
# MAGIC | Parent Dataset | Child Dataset | Join Key | Expected Relationship |
# MAGIC |---|---|---|---|
# MAGIC | Customers | Orders | customer_id | One-to-Many |
# MAGIC | Orders | Order Items | order_id | One-to-Many |
# MAGIC | Orders | Payments | order_id | One-to-Many |
# MAGIC | Orders | Reviews | order_id | One-to-Many (validate) |
# MAGIC | Products | Order Items | product_id | One-to-Many |
# MAGIC | Sellers | Order Items | seller_id | One-to-Many |
# MAGIC | Products | Category Translation | product_category_name | Many-to-One lookup (validate) |
# MAGIC | Customers | Geolocation | zip_code_prefix | Potentially Many-to-Many |
# MAGIC | Sellers | Geolocation | zip_code_prefix | Potentially Many-to-Many |
# MAGIC
# MAGIC ## Relationship Considerations
# MAGIC
# MAGIC - Orders can contain multiple order items.
# MAGIC - Orders can have multiple payment records.
# MAGIC - Review relationships should be validated before assuming one review per order.
# MAGIC - ZIP code prefixes may map to multiple geolocation records.
# MAGIC - Joins must be checked for row multiplication before calculating metrics.
# MAGIC - Relationship assumptions will be validated during Silver layer development.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC ## Day 3 Decisions & Checkpoint
# MAGIC
# MAGIC ### Completed
# MAGIC - Established intended grain for all nine source datasets.
# MAGIC - Identified candidate keys and key anomaly in the reviews dataset.
# MAGIC - Mapped expected source relationships.
# MAGIC - Identified risks associated with one-to-many joins.
# MAGIC - Defined the Bronze ingestion strategy.
# MAGIC
# MAGIC ### Architecture decisions
# MAGIC - Each CSV source will be ingested into its own Bronze Delta table.
# MAGIC - Raw records will be preserved.
# MAGIC - Ingestion metadata will be added.
# MAGIC - No blanket deduplication or business transformations in Bronze.
# MAGIC - Silver will be responsible for standardization and validation.
# MAGIC - Gold will contain business-ready analytics.
# MAGIC
# MAGIC ### Outstanding items
# MAGIC - Validate relationships during implementation.
# MAGIC - Implement initial Bronze ingestion.
# MAGIC - Validate Bronze tables against source record counts.
# MAGIC
# MAGIC ### Next session
# MAGIC Build the reusable Bronze ingestion pipeline.
# MAGIC

# COMMAND ----------

