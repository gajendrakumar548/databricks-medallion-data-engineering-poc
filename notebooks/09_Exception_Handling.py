# Databricks notebook source
# MAGIC %md
# MAGIC ### STEP 2 - Import **Libraries**

# COMMAND ----------

from datetime import datetime

from pyspark.sql import Row
from pyspark.sql.functions import col

import traceback

# COMMAND ----------

# MAGIC %md
# MAGIC ### STEP 3 - Reusable Logging **Function**

# COMMAND ----------

from pyspark.sql.types import *

log_schema = StructType([
    StructField("log_time", TimestampType(), True),
    StructField("pipeline_name", StringType(), True),
    StructField("layer", StringType(), True),
    StructField("table_name", StringType(), True),
    StructField("status", StringType(), True),
    StructField("records_processed", IntegerType(), True),
    StructField("message", StringType(), True)
])

def write_log(
    pipeline_name,
    layer,
    table_name,
    status,
    records_processed,
    message
):

    log_data = [

        (
            datetime.now(),
            pipeline_name,
            layer,
            table_name,
            status,
            records_processed,
            message
        )

    ]

    log_df = spark.createDataFrame(
        log_data,
        schema=log_schema
    )

    log_df.write \
          .mode("append") \
          .saveAsTable("databricks_poc.audit.pipeline_log")

# COMMAND ----------

# MAGIC %md
# MAGIC ### STEP 4 - Create TRY **Block**

# COMMAND ----------

try:

    print("Pipeline Started")

except Exception:

    pass

# COMMAND ----------

# MAGIC %md
# MAGIC ### STEP 5 - Write STARTED **Log**

# COMMAND ----------

try:

    write_log(
        pipeline_name="Customer Pipeline",
        layer="Silver",
        table_name="customers",
        status="STARTED",
        records_processed=0,
        message="Pipeline Started"
    )

except Exception:

    pass

# COMMAND ----------

# MAGIC %md
# MAGIC ### STEP 6 - Read Bronze **Table**

# COMMAND ----------

customers_df = spark.table(
    "databricks_poc.bronze.customers"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### STEP 7 - Simulate **Transformation**

# COMMAND ----------

customers_df = customers_df.dropDuplicates()

customers_df = customers_df.fillna("Unknown")

# COMMAND ----------

# MAGIC %md
# MAGIC ### STEP 8 - Save **Silver**

# COMMAND ----------

customers_df.write \
.mode("overwrite") \
.format("delta") \
.saveAsTable("databricks_poc.silver.customers")

# COMMAND ----------

# MAGIC %md
# MAGIC ### STEP 9 - Write SUCCESS **Log**

# COMMAND ----------

write_log(

    pipeline_name="Customer Pipeline",

    layer="Silver",

    table_name="customers",

    status="SUCCESS",

    records_processed=customers_df.count(),

    message="Pipeline Completed Successfully"

)

# COMMAND ----------

# MAGIC %md
# MAGIC ### STEP 10 - Return Success to **ADF**

# COMMAND ----------

dbutils.notebook.exit("SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC ### STEP 11 - Exception **Block**

# COMMAND ----------

try:

    print("Pipeline Started")

    customers_df = spark.table(
        "databricks_poc.bronze.customers"
    )

    customers_df = customers_df.dropDuplicates()

    customers_df.write \
        .mode("overwrite") \
        .format("delta") \
        .saveAsTable("databricks_poc.silver.customers")

    print("Pipeline Completed")

except Exception as e:

    print("Error occurred")

    print(str(e))

# COMMAND ----------

try:

    write_log(
        "Customer Pipeline",
        "Silver",
        "customers",
        "STARTED",
        0,
        "Pipeline Started"
    )

    customers_df = spark.table(
        "databricks_poc.bronze.customers"
    )

    customers_df = customers_df.dropDuplicates()

    customers_df.write \
        .mode("overwrite") \
        .format("delta") \
        .saveAsTable("databricks_poc.silver.customers")

    write_log(
        "Customer Pipeline",
        "Silver",
        "customers",
        "SUCCESS",
        customers_df.count(),
        "Pipeline Completed Successfully"
    )

    dbutils.notebook.exit("SUCCESS")

except Exception as e:

    error_message = str(e)

    write_log(
        "Customer Pipeline",
        "Silver",
        "customers",
        "FAILED",
        0,
        error_message
    )

    dbutils.notebook.exit(
        "FAILED : " + error_message
    )

# COMMAND ----------

customers_df = spark.table("databricks_poc.bronze.customers")

# COMMAND ----------

customers_df = spark.table("databricks_poc.bronze.customer123")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM databricks_poc.audit.pipeline_log
# MAGIC ORDER BY log_time DESC;