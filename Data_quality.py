# Databricks notebook source
df=spark.read.csv("/Volumes/main/default/sales/sales_data.csv",header=True,inferSchema=True)
df.show()



# COMMAND ----------

df.columns
# Check nulls
from pyspark.sql.functions import col, sum

df.select([sum(col(c).isNull().cast("int")).alias(c) for c in df.columns]).show()

# COMMAND ----------

# Check duplicate count
print("Duplicate count:", df.count() - df.dropDuplicates().count())

# COMMAND ----------

print("Data loaded successfully")
print(f"Total records: {df.count()}")

# COMMAND ----------

df.repartition(4)
#improve parallel processing

# COMMAND ----------

# Simulating S3 path
raw_path = "s3://bucket-name/raw/sales_data.csv"