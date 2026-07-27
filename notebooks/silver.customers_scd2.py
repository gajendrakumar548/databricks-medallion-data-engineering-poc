# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE databricks_poc.silver.customers_scd2 AS
# MAGIC
# MAGIC SELECT
# MAGIC customer_id,
# MAGIC name,
# MAGIC email,
# MAGIC city,
# MAGIC country,
# MAGIC
# MAGIC CURRENT_DATE() AS effective_date,
# MAGIC
# MAGIC CAST(NULL AS DATE) AS end_date,
# MAGIC
# MAGIC TRUE AS is_current
# MAGIC
# MAGIC FROM databricks_poc.silver.customers;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM databricks_poc.silver.customers_scd2
# MAGIC LIMIT 10;