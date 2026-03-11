# Databricks notebook source
#read from the governed Bronze table instead of directly from file paths.

bronze_df = spark.table("de_project.raw.bronze_orders")

display(bronze_df)

# COMMAND ----------

from pyspark.sql.functions import col, to_date, current_timestamp

silver_df = (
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

display(silver_df)

# COMMAND ----------

#stores the Silver layer physically in ADLS as Delta files.

silver_path = "abfss://de-project@businessorder.dfs.core.windows.net/project-data/silver/business_orders"

(silver_df.write
    .format("delta")
    .mode("overwrite")
    .save(silver_path))

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS de_project.curated.silver_orders
# MAGIC USING DELTA
# MAGIC LOCATION 'abfss://de-project@businessorder.dfs.core.windows.net/project-data/silver/business_orders';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM de_project.curated.silver_orders LIMIT 10;