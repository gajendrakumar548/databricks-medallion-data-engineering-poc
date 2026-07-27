# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS databricks_poc.bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS databricks_poc.silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS databricks_poc.gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS databricks_poc.bronze.raw_files;

# COMMAND ----------

# MAGIC %md
# MAGIC ## # Customers csv move to Bonze **layer**

# COMMAND ----------

customers_df = (
    spark.read
         .format("csv")
         .option("header", "true")
         .option("inferSchema", "true")
         .load("/Volumes/databricks_poc/bronze/raw_files/customers.csv")
)

# COMMAND ----------

customers_df.show(5)

# COMMAND ----------

customers_df.printSchema()

# COMMAND ----------

customers_df.count()

# COMMAND ----------

customers_df.write \
            .format("delta") \
            .mode("overwrite") \
            .saveAsTable("databricks_poc.bronze.customers")

# COMMAND ----------

spark.sql("SELECT * FROM databricks_poc.bronze.customers LIMIT 10").show()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*)
# MAGIC     FROM databricks_poc.bronze.customers

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC # Products csv move to Bonze **layer**

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 1: Read the product csv file.****

# COMMAND ----------

products_df = (
    spark.read
         .format("csv")
         .option("header", "true")
         .option("inferSchema", "true")
         .load("/Volumes/databricks_poc/bronze/raw_files/products.csv")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### ## Step 2: Validate the **data**

# COMMAND ----------

products_df.show(5)
products_df.printSchema()
products_df.count()

         

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3: Write the Delta **table**

# COMMAND ----------

products_df.write \
           .format("delta") \
           .mode("overwrite") \
           .saveAsTable("databricks_poc.bronze.products")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4: Validate the delta table **data**

# COMMAND ----------

spark.sql("SELECT * FROM databricks_poc.bronze.products LIMIT 10").show(5)



# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*)
# MAGIC FROM databricks_poc.bronze.customers

# COMMAND ----------

# MAGIC %md
# MAGIC ## # Orders csv move to Bonze **layer**

# COMMAND ----------

# Step 1:
orders_df = (
    spark.read
         .format("csv")
         .option("header", "true")
         .option("inferSchema", "true")
         .load("/Volumes/databricks_poc/bronze/raw_files/orders.csv")
)



# COMMAND ----------

# Step 2:

orders_df.show(5)
orders_df.printSchema()

    

# COMMAND ----------

# Step 3:
orders_df.write \
          .format("delta") \
          .mode("overwrite") \
          .saveAsTable("databricks_poc.bronze.orders")

# COMMAND ----------

# Step 4: 
spark.sql("SELECT * FROM databricks_poc.bronze.orders LIMIT 10").show(5)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*)
# MAGIC FROM databricks_poc.bronze.customers

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM databricks_poc.bronze.customers LIMIT 10;
# MAGIC
# MAGIC SELECT * FROM databricks_poc.bronze.products LIMIT 10;
# MAGIC
# MAGIC SELECT * FROM databricks_poc.bronze.orders LIMIT 10;