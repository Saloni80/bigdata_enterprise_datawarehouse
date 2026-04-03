# Databricks notebook source
df=spark.read.csv("/Volumes/main/default/sales/sales_data.csv",header=True,inferSchema=True)
df.show()


# COMMAND ----------

df=df.dropDuplicates()
df.show()

# COMMAND ----------

df=df.fillna({"amount":0})
df.show()

# COMMAND ----------

