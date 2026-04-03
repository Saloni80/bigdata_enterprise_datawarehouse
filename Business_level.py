# Databricks notebook source
df=spark.read.csv("/Volumes/main/default/sales/sales_data.csv",header=True,inferSchema=True)
df.show()

from pyspark.sql.functions import col, sum

top_products = df.groupBy("product_id") \
    .agg(sum("amount").alias("total_sales")) \
    .orderBy(col("total_sales").desc())



# COMMAND ----------

top_products.show()

# COMMAND ----------

top_products.show(truncate=False)

# COMMAND ----------

display(top_products)

# COMMAND ----------

category_sales = df.groupBy("product_category") \
    .agg(sum("amount").alias("total_sales")) \
    .orderBy(col("total_sales").desc())

category_sales.show()

# COMMAND ----------

payment_analysis = df.groupBy("payment_method") \
    .agg(sum("amount").alias("total_sales"))

display(payment_analysis)

# COMMAND ----------

from pyspark.sql.functions import col

df = df.withColumn("total_value", col("amount") * col("quantity"))


daily_sales = df.groupBy("order_date") \
    .agg(sum("total_value").alias("daily_sales"))

daily_sales.show()

# COMMAND ----------

top_products.write.mode("overwrite").saveAsTable("main.default.top_products")

payment_analysis.write.mode("overwrite").saveAsTable("main.default.payment_summary")

daily_sales.write.mode("overwrite").saveAsTable("main.default.daily_sales")

# COMMAND ----------

df.write.mode("overwrite").saveAsTable("main.default.gold_sales")