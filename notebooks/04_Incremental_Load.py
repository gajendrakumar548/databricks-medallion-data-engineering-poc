# Databricks notebook source
from pyspark.sql import Row

incremental_orders = [

    Row(
        product_id=23,
        customer_id=171,
        order_id=877,
        quantity=5,
        order_date="2024-10-25",
        name="Madison Moran",
        email="glasskayla@example.com",
        city="Rodneyshire",
        country="DENMARK",
        product_name="PRODUCT_23",
        category="ELECTRONICS",
        price=2767.26,
        stock=100,
        total_amount=13836.30
    ),

    Row(
        product_id=300,
        customer_id=500,
        order_id=1500,
        quantity=2,
        order_date="2024-11-01",
        name="John Smith",
        email="john@example.com",
        city="London",
        country="UK",
        product_name="PRODUCT_300",
        category="ELECTRONICS",
        price=800.0,
        stock=50,
        total_amount=1600.0
    )

]

incremental_df = spark.createDataFrame(incremental_orders)
incremental_df.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2: Save Incremental **Data**

# COMMAND ----------

incremental_df.write \
    .mode("overwrite") \
        .format("delta") \
            .saveAsTable("databricks_poc.silver.incremental_orders")

# COMMAND ----------

spark.sql("select * from databricks_poc.silver.incremental_orders").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### MERGE Fact order **table**

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO databricks_poc.silver.orders as target
# MAGIC using databricks_poc.silver.incremental_orders as source
# MAGIC on target.order_id = source.order_id
# MAGIC when matched then update set *
# MAGIC when not matched then insert *

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM databricks_poc.silver.orders
# MAGIC WHERE order_id = 877;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM databricks_poc.silver.orders
# MAGIC WHERE order_id = 1500;