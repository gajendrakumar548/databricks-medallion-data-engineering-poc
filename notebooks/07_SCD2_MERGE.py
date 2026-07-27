# Databricks notebook source
# MAGIC %md
# MAGIC ### STEP 2 — Read Current **Table**

# COMMAND ----------

customers_scd2 = spark.table("databricks_poc.silver.customers_scd2")

customers_scd2.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### STEP 3 — Create Today's Incremental **File**

# COMMAND ----------

from pyspark.sql import Row

incremental_customer = [

    Row(
        customer_id=171,
        name="Madison Moran",
        email="glasskayla@example.com",
        city="Chicago",
        country="USA"
    )

]

incremental_df = spark.createDataFrame(incremental_customer)

incremental_df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### STEP 4 — Save Incremental **File**

# COMMAND ----------

incremental_df.write \
.mode("overwrite") \
.format("delta") \
.saveAsTable("databricks_poc.silver.incremental_customer_merge")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM databricks_poc.silver.incremental_customer_merge;

# COMMAND ----------

# MAGIC %md
# MAGIC ### STEP 7 — Create a Prepared **Source**

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE TEMP VIEW customer_merge_source AS
# MAGIC
# MAGIC -- Row for UPDATE
# MAGIC SELECT
# MAGIC customer_id,
# MAGIC name,
# MAGIC email,
# MAGIC city,
# MAGIC country,
# MAGIC customer_id AS merge_key
# MAGIC FROM databricks_poc.silver.incremental_customer_merge
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- Row for INSERT
# MAGIC SELECT
# MAGIC customer_id,
# MAGIC name,
# MAGIC email,
# MAGIC city,
# MAGIC country,
# MAGIC NULL AS merge_key
# MAGIC FROM databricks_poc.silver.incremental_customer_merge;

# COMMAND ----------

# MAGIC %md
# MAGIC ### STEP 8 — Execute **MERGE**

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO databricks_poc.silver.customers_scd2 AS target
# MAGIC
# MAGIC USING customer_merge_source AS source
# MAGIC
# MAGIC ON target.customer_id = source.merge_key
# MAGIC AND target.is_current = TRUE
# MAGIC
# MAGIC WHEN MATCHED
# MAGIC AND (
# MAGIC        target.city <> source.city
# MAGIC     OR target.country <> source.country
# MAGIC     OR target.email <> source.email
# MAGIC )
# MAGIC THEN UPDATE SET
# MAGIC     target.end_date = CURRENT_DATE(),
# MAGIC     target.is_current = FALSE
# MAGIC
# MAGIC WHEN NOT MATCHED
# MAGIC THEN INSERT (
# MAGIC     customer_id,
# MAGIC     name,
# MAGIC     email,
# MAGIC     city,
# MAGIC     country,
# MAGIC     effective_date,
# MAGIC     end_date,
# MAGIC     is_current
# MAGIC )
# MAGIC VALUES (
# MAGIC     source.customer_id,
# MAGIC     source.name,
# MAGIC     source.email,
# MAGIC     source.city,
# MAGIC     source.country,
# MAGIC     CURRENT_DATE(),
# MAGIC     NULL,
# MAGIC     TRUE
# MAGIC );

# COMMAND ----------

# MAGIC %md
# MAGIC ### STEP 9 — Verify the **Result**

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC
# MAGIC FROM databricks_poc.silver.customers_scd2
# MAGIC
# MAGIC WHERE customer_id = 171
# MAGIC
# MAGIC ORDER BY effective_date;