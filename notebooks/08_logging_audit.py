# Databricks notebook source
# MAGIC %md
# MAGIC ### Step **1** - Create an Audit Schema

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS databricks_poc.audit;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step **2** - Create a Log Table

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS databricks_poc.audit.pipeline_log
# MAGIC (
# MAGIC log_time TIMESTAMP,
# MAGIC
# MAGIC pipeline_name STRING,
# MAGIC
# MAGIC layer STRING,
# MAGIC
# MAGIC table_name STRING,
# MAGIC
# MAGIC status STRING,
# MAGIC
# MAGIC records_processed INT,
# MAGIC
# MAGIC message STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step **3** - Verify

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM databricks_poc.audit.pipeline_log;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4 - Create a Logging **Function**

# COMMAND ----------

from pyspark.sql import Row
from datetime import datetime
from pyspark.sql.functions import col

def write_log(
    pipeline_name,
    layer,
    table_name,
    status,
    records_processed,
    message
):

    log_data = [

        Row(
            log_time=datetime.now(),
            pipeline_name=pipeline_name,
            layer=layer,
            table_name=table_name,
            status=status,
            records_processed=records_processed,
            message=message
        )

    ]



    log_df = spark.createDataFrame(log_data)

    log_df = log_df.withColumn(
        "records_processed",
        col("records_processed").cast("int")
    )

    log_df.write \
        .mode("append") \
        .saveAsTable("databricks_poc.audit.pipeline_log")


# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 5 - Log Pipeline **Start**

# COMMAND ----------

write_log(
    pipeline_name="Customer Pipeline",
    layer="Silver",
    table_name="customers",
    status="STARTED",
    records_processed=0,
    message="Silver transformation started"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 6 - Perform the **Transformation**

# COMMAND ----------

customers_df = spark.table("databricks_poc.bronze.customers")

customers_df = customers_df.dropDuplicates()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 7 - Log **Success**

# COMMAND ----------

record_count = customers_df.count()

write_log(
    pipeline_name="Customer Pipeline",
    layer="Silver",
    table_name="customers",
    status="SUCCESS",
    records_processed=record_count,
    message="Silver transformation completed successfully"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 8 - Verify **Logs**

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM databricks_poc.audit.pipeline_log
# MAGIC ORDER BY log_time DESC;