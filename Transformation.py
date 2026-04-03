# Databricks notebook source
df=spark.read.csv("/Volumes/main/default/sales/sales_data.csv",header=True,inferSchema=True)
df.show()

from pyspark.sql.functions import col
df=df.withColumn("amount",col("amount").cast("double"))

# COMMAND ----------

df=df.withColumn("Total_value",col("amount")*col("quantity"))
df.show()

# COMMAND ----------

df.write.mode("overwrite").saveAsTable("main.default.clean_sales")

# COMMAND ----------

from pyspark.sql.functions import sum

df_agg = df.groupBy("city").agg(sum("amount").alias("total_sales"))
df_agg.show()

# COMMAND ----------

df_agg.write.mode("overwrite").saveAsTable("main.default.clean_sales_summary")