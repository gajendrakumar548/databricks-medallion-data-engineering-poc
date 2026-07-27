# Databricks notebook source
customers_df = spark.table("databricks_poc.silver.customers")

products_df = spark.table("databricks_poc.silver.products")

orders_df = spark.table("databricks_poc.silver.orders")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3: Create **dim_customers**

# COMMAND ----------

customers_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("databricks_poc.gold.dim_customers")

# COMMAND ----------

products_df.write \
    .mode("overwrite") \
        .format("delta") \
            .saveAsTable("databricks_poc.gold.dim_products")

# COMMAND ----------

orders_df.write \
    .mode("overwrite") \
        .format("delta") \
            .saveAsTable("databricks_poc.gold.fact_orders")

# COMMAND ----------

spark.sql("select * from databricks_poc.gold.dim_customers limit 10").show()
spark.sql("select * from databricks_poc.gold.dim_products limit 10").show()
spark.sql("select * from databricks_poc.gold.fact_orders limit 10").show()
