# Databricks notebook source
# MAGIC %md
# MAGIC ### Read the Silver **Tables**

# COMMAND ----------

customers_df = spark.table("databricks_poc.silver.customers")

products_df = spark.table("databricks_poc.silver.products")

orders_df = spark.table("databricks_poc.silver.orders")

# COMMAND ----------

customers_df.show(5)

orders_df.show(5)

products_df.show(5)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Join Orders with **Customers**

# COMMAND ----------

orders_customers_df = orders_df.join(
    customers_df,
    on ="customer_id",
    how ="inner"
                                     
                                     )

# COMMAND ----------

orders_customers_df.show(5)

# COMMAND ----------

orders_customers_df.printSchema()
orders_customers_df.show(10)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Check the Products **Schema**

# COMMAND ----------

products_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Join **Products**

# COMMAND ----------

orders_business_df = orders_customers_df.join(
    products_df,
    on ="product_id",
    how ="inner"
    )

orders_business_df.show(10)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create a Business **Column**

# COMMAND ----------

from pyspark.sql.functions import col
orders_business_df = orders_business_df.withColumn(
    "total_amount",
    col("quantity") * col("price")

)


# COMMAND ----------

from pyspark.sql.functions import col,round
orders_business_df = orders_business_df.withColumn("total_amount",
                              round(col("total_amount"),2)
                              )

# COMMAND ----------

# MAGIC %md
# MAGIC ### **Verify**

# COMMAND ----------

orders_business_df.select(
    "order_id",
    "product_name",
    "quantity",
    "price",
    "total_amount"
    ).show(5)
orders_business_df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create the Gold Fact **Table**

# COMMAND ----------

orders_business_df.write.option('mergeSchema', 'true') \
            .mode("overwrite") \
                .format("delta") \
                    .saveAsTable("databricks_poc.gold.fact_orders")

# COMMAND ----------

spark.sql("select * from databricks_poc.gold.fact_orders limit 5").display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Report 1: Total **Sales**

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
# MAGIC ROUND(SUM(total_amount), 2) as total_sales
# MAGIC FROM databricks_poc.gold.fact_orders

# COMMAND ----------

# MAGIC %md
# MAGIC ### Report 2: Top 10 **Customers**

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC name,
# MAGIC ROUND(SUM(total_amount), 2) as total_sales
# MAGIC FROM databricks_poc.gold.fact_orders
# MAGIC GROUP BY name
# MAGIC ORDER BY total_sales DESC
# MAGIC LIMIT 10;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Report 3: Top Selling **Products**

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC product_name,
# MAGIC SUM(quantity) AS total_quantity,
# MAGIC ROUND(SUM(total_amount), 2) AS total_sales
# MAGIC FROM databricks_poc.gold.fact_orders
# MAGIC GROUP BY product_name
# MAGIC ORDER BY total_sales DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Report 4: Sales by **Country**

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC country,
# MAGIC ROUND(SUM(total_amount), 2) AS total_sales
# MAGIC FROM databricks_poc.gold.fact_orders
# MAGIC GROUP BY country
# MAGIC ORDER BY total_sales DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Report 5: Sales by **Category**

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC category,
# MAGIC ROUND(SUM(total_amount), 2) AS total_sales
# MAGIC FROM databricks_poc.gold.fact_orders
# MAGIC GROUP BY category
# MAGIC ORDER BY total_sales DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Report 6: Monthly Sales **Trend**

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC DATE_FORMAT(order_date, 'yyyy-MM') AS month,
# MAGIC ROUND(SUM(total_amount), 2) AS total_sales
# MAGIC FROM databricks_poc.gold.fact_orders
# MAGIC GROUP BY DATE_FORMAT(order_date, 'yyyy-MM')
# MAGIC ORDER BY (ROUND(SUM(total_amount), 2)) DESC;