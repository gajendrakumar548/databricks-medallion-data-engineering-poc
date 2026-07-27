# Databricks notebook source
# MAGIC %md
# MAGIC ### STEP **1** — Create the SCD2 Table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE TABLE databricks_poc.silver.customers_scd2
# MAGIC (
# MAGIC customer_id INT,
# MAGIC name STRING,
# MAGIC email STRING,
# MAGIC city STRING,
# MAGIC country STRING,
# MAGIC
# MAGIC effective_date DATE,
# MAGIC end_date DATE,
# MAGIC
# MAGIC is_current BOOLEAN
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC ### STEP **2** — Load Existing Customers

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC INSERT INTO databricks_poc.silver.customers_scd2
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC customer_id,
# MAGIC name,
# MAGIC email,
# MAGIC city,
# MAGIC country,
# MAGIC
# MAGIC CURRENT_DATE(),
# MAGIC
# MAGIC NULL,
# MAGIC
# MAGIC TRUE
# MAGIC
# MAGIC FROM databricks_poc.silver.customers;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM databricks_poc.silver.customers_scd2
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ### STEP 5 — Create Today's Incremental **File**

# COMMAND ----------

from pyspark.sql import Row

incremental_customer = [

Row(
customer_id=171,
name="Madison Moran",
email="glasskayla@example.com",
city="Boston",
country="USA"
)

]

incremental_df = spark.createDataFrame(incremental_customer)

incremental_df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### STEP **5** — Save Incremental Data

# COMMAND ----------

incremental_df.write \
.mode("overwrite") \
.format("delta") \
.saveAsTable("databricks_poc.silver.incremental_customer_scd2")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM databricks_poc.silver.incremental_customer_scd2;

# COMMAND ----------

# MAGIC %md
# MAGIC ### STEP 7 — Find Changed **Records**

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC t.customer_id,
# MAGIC
# MAGIC t.city AS old_city,
# MAGIC
# MAGIC s.city AS new_city
# MAGIC
# MAGIC FROM databricks_poc.silver.customers_scd2 t
# MAGIC
# MAGIC JOIN databricks_poc.silver.incremental_customer_scd2 s
# MAGIC
# MAGIC ON t.customer_id = s.customer_id
# MAGIC
# MAGIC WHERE
# MAGIC
# MAGIC t.is_current = TRUE
# MAGIC
# MAGIC AND
# MAGIC
# MAGIC (
# MAGIC t.city <> s.city
# MAGIC OR t.country <> s.country
# MAGIC OR t.email <> s.email
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC ### STEP 8 — Expire the Old **Record**

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC UPDATE databricks_poc.silver.customers_scd2
# MAGIC
# MAGIC SET
# MAGIC
# MAGIC end_date = CURRENT_DATE(),
# MAGIC
# MAGIC is_current = FALSE
# MAGIC
# MAGIC WHERE
# MAGIC
# MAGIC customer_id IN
# MAGIC
# MAGIC (
# MAGIC
# MAGIC SELECT t.customer_id
# MAGIC
# MAGIC FROM databricks_poc.silver.customers_scd2 t
# MAGIC
# MAGIC JOIN databricks_poc.silver.incremental_customer_scd2 s
# MAGIC
# MAGIC ON t.customer_id=s.customer_id
# MAGIC
# MAGIC WHERE
# MAGIC
# MAGIC t.is_current=TRUE
# MAGIC
# MAGIC AND
# MAGIC
# MAGIC (
# MAGIC t.city<>s.city
# MAGIC OR t.country<>s.country
# MAGIC OR t.email<>s.email
# MAGIC )
# MAGIC
# MAGIC )
# MAGIC
# MAGIC AND is_current=TRUE;

# COMMAND ----------

# MAGIC %md
# MAGIC ### STEP 9 — Insert the New **Version**

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC INSERT INTO databricks_poc.silver.customers_scd2
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC customer_id,
# MAGIC name,
# MAGIC email,
# MAGIC city,
# MAGIC country,
# MAGIC
# MAGIC CURRENT_DATE(),
# MAGIC
# MAGIC NULL,
# MAGIC
# MAGIC TRUE
# MAGIC
# MAGIC FROM databricks_poc.silver.incremental_customer_scd2;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM databricks_poc.silver.customers_scd2
# MAGIC
# MAGIC WHERE customer_id=171
# MAGIC
# MAGIC ORDER BY effective_date;

# COMMAND ----------

# MAGIC %md
# MAGIC