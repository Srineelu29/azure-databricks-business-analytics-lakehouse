# Databricks notebook source
landing_path = "abfss://de-project@businessorder.dfs.core.windows.net/project-data/landing/business_orders"

bronze_path = "abfss://de-project@businessorder.dfs.core.windows.net/project-data/bronze/business_orders"



# COMMAND ----------

df = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(landing_path)

display(df)

# COMMAND ----------

from pyspark.sql.functions import current_timestamp     #imports a Spark function called current_timestamp()

bronze_df = df.withColumn("ingestion_timestamp", current_timestamp())   #Spark creates a new DataFrame with added new column called ingestion_timestamp with current timestamp

bronze_df.write.format("delta") \
    .mode("overwrite") \
    .save(bronze_path)                                       #Spark to save the data in Delta format, 
                                                             #Delete existing data in the folder Write newdata
                                                             

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS de_project.raw.bronze_orders
# MAGIC USING DELTA
# MAGIC LOCATION 'abfss://de-project@businessorder.dfs.core.windows.net/project-data/bronze/business_orders'

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM de_project.raw.bronze_orders

# COMMAND ----------

incremental_path = "abfss://de-project@businessorder.dfs.core.windows.net/project-data/landing/business_orders/incremental_batch_1"

bronze_path = "abfss://de-project@businessorder.dfs.core.windows.net/project-data/bronze/business_orders"

df = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load(incremental_path)

# COMMAND ----------

from pyspark.sql.functions import current_timestamp

bronze_df = df.withColumn("ingestion_timestamp", current_timestamp())

bronze_df.write.format("delta") \
    .mode("append") \
    .save(bronze_path)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) FROM de_project.raw.bronze_orders;