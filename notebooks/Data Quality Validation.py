# Databricks notebook source
from pyspark.sql.functions import col, abs as sql_abs, count, when

silver_df = spark.table("de_project.curated.silver_orders")

display(silver_df)

# COMMAND ----------

null_check = silver_df.select(
    count(when(col("Order_ID").isNull(), True)).alias("null_order_id"),
    count(when(col("Customer_ID").isNull(), True)).alias("null_customer_id"),
    count(when(col("Order_Date").isNull(), True)).alias("null_order_date")
)

display(null_check)

# COMMAND ----------

numeric_check = silver_df.select(
    count(when(col("Quantity") <= 0, True)).alias("invalid_quantity"),
    count(when(col("Unit_Price") < 0, True)).alias("invalid_unit_price"),
    count(when(col("Revenue") < 0, True)).alias("invalid_revenue"),
    count(when(col("Cost") < 0, True)).alias("invalid_cost")
)

display(numeric_check)

# COMMAND ----------

profit_check = silver_df.select(
    count(
        when(
            sql_abs(col("Profit") - (col("Revenue") - col("Cost"))) > 0.01,
            True
        )
    ).alias("invalid_profit_records")
)

display(profit_check)

# COMMAND ----------

from pyspark.sql import Row

null_row = null_check.collect()[0]
numeric_row = numeric_check.collect()[0]
profit_row = profit_check.collect()[0]

quality_summary = spark.createDataFrame([
    Row(
        null_order_id = null_row["null_order_id"],
        null_customer_id = null_row["null_customer_id"],
        null_order_date = null_row["null_order_date"],
        invalid_quantity = numeric_row["invalid_quantity"],
        invalid_unit_price = numeric_row["invalid_unit_price"],
        invalid_revenue = numeric_row["invalid_revenue"],
        invalid_cost = numeric_row["invalid_cost"],
        invalid_profit_records = profit_row["invalid_profit_records"]
    )
])

display(quality_summary)

# COMMAND ----------

quality_path = "abfss://de-project@businessorder.dfs.core.windows.net/project-data/gold/data_quality_report"

(quality_summary.write
    .format("delta")
    .mode("overwrite")
    .save(quality_path))

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS de_project.analytics.data_quality_report
# MAGIC USING DELTA
# MAGIC LOCATION 'abfss://de-project@businessorder.dfs.core.windows.net/project-data/gold/data_quality_report';