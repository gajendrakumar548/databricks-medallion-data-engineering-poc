# Databricks notebook source
customers_df = spark.table("databricks_poc.bronze.customers")

customers_df.show(5)

# COMMAND ----------

customers_df.count()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Check Duplicates records ****

# COMMAND ----------

customers_df.groupBy("customer_id") \
    .count() \
    .filter("count >1") \
    .show()
    

# COMMAND ----------

# MAGIC %md
# MAGIC ###1.  Remove duplicates **records & Validate the count**

# COMMAND ----------


print("Before:", customers_df.count())
customers_clean_df = customers_df.dropDuplicates()
print("After", customers_df.dropDuplicates().count())

# COMMAND ----------

# MAGIC %md
# MAGIC ###2. Replace  Null **values with Unknown**

# COMMAND ----------

from pyspark.sql.functions import col, sum

customers_df.select(
    [sum(col(c).isNull().cast("int")).alias(c) for c in customers_df.columns]
).show()

# COMMAND ----------

customers_clean_df = customers_clean_df.fillna({
    "city" : "Unknown",
    "country" : "Unknown"

})

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3: Remove Extra **Spaces**

# COMMAND ----------

from pyspark.sql.functions import trim

customers_clean_df= customers_clean_df.withColumn("name",
                              trim(col("name")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 4: Standardize **Text**

# COMMAND ----------

from pyspark.sql.functions import upper

customers_clean_df.withColumn("country",
                              upper(col("country")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5: Save the Silver **Table**

# COMMAND ----------

customers_clean_df.write \
                  .mode("overwrite") \
                  .format("delta")  \
                  .saveAsTable("databricks_poc.silver.customers")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM databricks_poc.silver.customers
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Silver **Products**

# COMMAND ----------

products_df = spark.table("databricks_poc.bronze.products")

products_df.show(5)

# COMMAND ----------

products_df.groupBy("product_id") \
    .count() \
    .filter("count >1") \
    .show()

# COMMAND ----------

print("Before: ", products_df.count())
prodcut_clean_df = products_df.dropDuplicates()
print("After: ", prodcut_clean_df.count())

# COMMAND ----------

from pyspark.sql.functions import col,sum

prodcut_clean_df = prodcut_clean_df.fillna({
    "product_name" : "Unknown",
    "category" : "Unknown"
})

# COMMAND ----------

from pyspark.sql.functions import trim
prodcut_clean_df = prodcut_clean_df.withColumn("product_name",
                                               trim(col("product_name")))
prodcut_clean_df = prodcut_clean_df.withColumn("category",
                                               trim(col("category")))
                                               

# COMMAND ----------

from pyspark.sql.functions import upper
prodcut_clean_df = prodcut_clean_df.withColumn("category",
                                              upper(col("category")))
prodcut_clean_df = prodcut_clean_df.withColumn("product_name",
                                              upper(col("product_name")))



# COMMAND ----------

prodcut_clean_df.write \
     .mode("overwrite") \
         .format("delta") \
             .saveAsTable("databricks_poc.silver.products")

# COMMAND ----------

spark.sql("select * from databricks_poc.silver.products").show(10)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Orders table **valadite**

# COMMAND ----------

orders_df = spark.table("databricks_poc.bronze.orders")
orders_df.show(5)

# COMMAND ----------

orders_df.select(
    [sum(col(c).isNull().cast("int")).alias(c) for c in orders_df.columns]
).show()

# COMMAND ----------

orders_df.write \
    .mode("overwrite") \
        .format("delta") \
            .saveAsTable("databricks_poc.silver.orders")

# COMMAND ----------

spark.sql("select * from databricks_poc.silver.orders").show(5)