# Databricks notebook source
from pyspark.sql.functions import col, to_date, current_timestamp, row_number
from pyspark.sql.window import Window

bronze_df = spark.table("de_project.raw.bronze_orders")

display(bronze_df)

# COMMAND ----------

clean_df = (
    bronze_df
    .withColumn("Order_Date", to_date(col("Order_Date")))
    .withColumn("Quantity", col("Quantity").cast("int"))
    .withColumn("Unit_Price", col("Unit_Price").cast("double"))
    .withColumn("Revenue", col("Revenue").cast("double"))
    .withColumn("Cost", col("Cost").cast("double"))
    .withColumn("Profit", col("Profit").cast("double"))
    .filter(col("Order_ID").isNotNull())
    .filter(col("Customer_ID").isNotNull())
    .filter(col("Quantity") > 0)
    .filter(col("Unit_Price") >= 0)
    .filter(col("Revenue") >= 0)
    .withColumn("silver_processed_timestamp", current_timestamp())
)

# COMMAND ----------

window_spec = Window.partitionBy("Order_ID").orderBy(col("ingestion_timestamp").desc())

dedup_df = (
    clean_df
    .withColumn("rn", row_number().over(window_spec))
    .filter(col("rn") == 1)
    .drop("rn")
)

display(dedup_df)

# COMMAND ----------

from delta.tables import DeltaTable

silver_table_path = "abfss://de-project@businessorder.dfs.core.windows.net/project-data/silver/business_orders"

silver_delta = DeltaTable.forPath(spark, silver_table_path)

(
    silver_delta.alias("target")
    .merge(
        dedup_df.alias("source"),
        "target.Order_ID = source.Order_ID"
    )
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute()
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) FROM de_project.curated.silver_orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT Order_ID, COUNT(*) AS cnt
# MAGIC FROM de_project.curated.silver_orders
# MAGIC GROUP BY Order_ID
# MAGIC HAVING COUNT(*) > 1;