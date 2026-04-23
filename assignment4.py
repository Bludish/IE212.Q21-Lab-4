from pyspark.sql import SparkSession
from pyspark.sql.functions import year, month, count

spark = SparkSession.builder.appName("Task4_OrdersByTime").getOrCreate()

df_orders = spark.read.csv("Orders.csv", header=True, inferSchema=True, sep=";")

df_time_stats = df_orders.withColumn("Year", year("Order_Purchase_Timestamp")) \
	.withColumn("Month", month("Order_Purchase_Timestamp")) \
	.groupBy("Year", "Month") \
	.agg(count("Order_ID").alias("Total_Orders")) \
	.orderBy(["Year", "Month"], ascending=[True, False])

df_time_stats.show()

spark.stop()