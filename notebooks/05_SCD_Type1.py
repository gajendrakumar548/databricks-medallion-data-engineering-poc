# Databricks notebook source
# MAGIC %md
# MAGIC ### Step **1**: Read Current Silver Customer Table

# COMMAND ----------

customers_df = spark.sql("select * from databricks_poc.silver.customers")
customers_df.show(5)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step **2**: Check Existing Customer

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM databricks_poc.silver.customers
# MAGIC WHERE customer_id = 171;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4: Create Incremental Customer **Data**

# COMMAND ----------

from pyspark.sql import Row

incremental_customers = [

    Row(
        customer_id=171,
        name="Madison Moran",
        email="glasskayla@example.com",
        city="New York",
        country="USA"
    ),

    Row(
        customer_id=1001,
        name="Alex Johnson",
        email="alex@example.com",
        city="Chicago",
        country="USA"
    )

]

incremental_customer_df = spark.createDataFrame(incremental_customers)

incremental_customer_df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 5: Save Incremental **Table**

# COMMAND ----------

incremental_customer_df.write \
.mode("overwrite") \
.format("delta") \
.saveAsTable("databricks_poc.silver.incremental_customers")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM databricks_poc.silver.incremental_customers;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 6: MERGE (SCD Type 1)****

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO databricks_poc.silver.customers AS target
# MAGIC
# MAGIC USING databricks_poc.silver.incremental_customers AS source
# MAGIC
# MAGIC ON target.customer_id = source.customer_id
# MAGIC
# MAGIC WHEN MATCHED THEN
# MAGIC UPDATE SET
# MAGIC     target.name = source.name,
# MAGIC     target.email = source.email,
# MAGIC     target.city = source.city,
# MAGIC     target.country = source.country
# MAGIC
# MAGIC WHEN NOT MATCHED THEN
# MAGIC INSERT *

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM databricks_poc.silver.customers
# MAGIC WHERE customer_id = 171;