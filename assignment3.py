from pyspark.sql import SparkSession
from pyspark.sql.functions import count

spark = SparkSession.builder.appName("Task3_OrdersByCountry").getOrCreate()

df_customers = spark.read.csv("Customer_List.csv", header=True, inferSchema=True, sep=";")
df_orders = spark.read.csv("Orders.csv", header=True, inferSchema=True, sep=";")

df_joined = df_orders.join(df_customers, on="Customer_Trx_ID", how="inner")

df_country_stats = df_joined.groupBy("Customer_Country") \
	.agg(count("Order_ID").alias("Total_Orders")) \
	.orderBy("Total_Orders", ascending=False)

df_country_stats.show()

spark.stop()