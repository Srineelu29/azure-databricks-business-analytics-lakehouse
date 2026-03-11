# Databricks notebook source
from pyspark.sql.functions import col, sum as sql_sum, count, month, year

silver_df = spark.table("de_project.curated.silver_orders")

display(silver_df)

# COMMAND ----------

fact_orders_df = silver_df.select(
    "Order_ID",
    "Customer_ID",
    "Order_Date",
    "Region",
    "Product_Category",
    "Customer_Segment",
    "Payment_Method",
    "Quantity",
    "Unit_Price",
    "Revenue",
    "Cost",
    "Profit"
)

display(fact_orders_df)

# COMMAND ----------

fact_orders_path = "abfss://de-project@businessorder.dfs.core.windows.net/project-data/gold/fact_orders"

(fact_orders_df.write
    .format("delta")
    .mode("overwrite")
    .save(fact_orders_path))

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS de_project.analytics.fact_orders
# MAGIC USING DELTA
# MAGIC LOCATION 'abfss://de-project@businessorder.dfs.core.windows.net/project-data/gold/fact_orders';

# COMMAND ----------

sales_by_region_df = (
    silver_df.groupBy("Region")
    .agg(
        sql_sum("Revenue").alias("total_revenue"),
        sql_sum("Cost").alias("total_cost"),
        sql_sum("Profit").alias("total_profit"),
        count("Order_ID").alias("total_orders")
    )
)

display(sales_by_region_df)

# COMMAND ----------

sales_by_region_path = "abfss://de-project@businessorder.dfs.core.windows.net/project-data/gold/sales_by_region"

(sales_by_region_df.write
    .format("delta")
    .mode("overwrite")
    .save(sales_by_region_path))

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS de_project.analytics.sales_by_region
# MAGIC USING DELTA
# MAGIC LOCATION 'abfss://de-project@businessorder.dfs.core.windows.net/project-data/gold/sales_by_region';

# COMMAND ----------

sales_by_category_df = (
    silver_df.groupBy("Product_Category")
    .agg(
        sql_sum("Revenue").alias("total_revenue"),
        sql_sum("Cost").alias("total_cost"),
        sql_sum("Profit").alias("total_profit"),
        count("Order_ID").alias("total_orders")
    )
)

display(sales_by_category_df)

# COMMAND ----------

sales_by_category_path = "abfss://de-project@businessorder.dfs.core.windows.net/project-data/gold/sales_by_category"

(sales_by_category_df.write
    .format("delta")
    .mode("overwrite")
    .save(sales_by_category_path))

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS de_project.analytics.sales_by_category
# MAGIC USING DELTA
# MAGIC LOCATION 'abfss://de-project@businessorder.dfs.core.windows.net/project-data/gold/sales_by_category';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) FROM de_project.analytics.fact_orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM de_project.analytics.sales_by_region;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM de_project.analytics.sales_by_category;