# Databricks notebook source
from pyspark.sql.functions import col

silver_df = spark.table("de_project.curated.silver_orders")

# COMMAND ----------

existing_orders = silver_df.limit(3).toPandas()
existing_orders

# COMMAND ----------

from pyspark.sql import Row
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

# Example existing order IDs - replace with real ones you saw from silver_df.limit(3)
incremental_data = [
    # Existing records with changed values (updates)
    Row(Order_ID=1, Customer_ID="CUST3818", Order_Date="2024-01-05", Region="North",
        Product_Category="Electronics", Customer_Segment="Consumer", Payment_Method="Card",
        Quantity=5, Unit_Price=120.0, Revenue=600.0, Cost=450.0, Profit=150.0),

    Row(Order_ID=2, Customer_ID="CUST9689", Order_Date="2024-01-10", Region="South",
        Product_Category="Furniture", Customer_Segment="Corporate", Payment_Method="UPI",
        Quantity=3, Unit_Price=200.0, Revenue=600.0, Cost=480.0, Profit=120.0),

    Row(Order_ID=3, Customer_ID="CUST9147", Order_Date="2024-01-12", Region="West",
        Product_Category="Office Supplies", Customer_Segment="Home Office", Payment_Method="Cash",
        Quantity=4, Unit_Price=50.0, Revenue=200.0, Cost=140.0, Profit=60.0),

    # New records (inserts)
    Row(Order_ID=10001, Customer_ID="CUSTNEW1", Order_Date="2024-12-20", Region="East",
        Product_Category="Electronics", Customer_Segment="Consumer", Payment_Method="Card",
        Quantity=2, Unit_Price=300.0, Revenue=600.0, Cost=500.0, Profit=100.0),

    Row(Order_ID=10002, Customer_ID="CUSTNEW2", Order_Date="2024-12-21", Region="North",
        Product_Category="Furniture", Customer_Segment="Corporate", Payment_Method="UPI",
        Quantity=1, Unit_Price=800.0, Revenue=800.0, Cost=650.0, Profit=150.0)
]

incremental_df = spark.createDataFrame(incremental_data)

display(incremental_df)

# COMMAND ----------

incremental_landing_path = "abfss://de-project@businessorder.dfs.core.windows.net/project-data/landing/business_orders/incremental_batch_1"

(incremental_df.write
    .format("csv")
    .option("header", "true")
    .mode("overwrite")
    .save(incremental_landing_path))