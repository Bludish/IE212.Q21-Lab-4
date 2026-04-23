from pyspark.sql import SparkSession
from pyspark.sql.functions import sum, countDistinct

spark = SparkSession.builder.appName("Task10_SellerRanking").getOrCreate()

df_order_items = spark.read.csv("Order_Items.csv", header=True, inferSchema=True, sep=";")

df_seller_stats = df_order_items.withColumn("Total_Item_Value", df_order_items["Price"] + df_order_items["Freight_Value"]) \
	.groupBy("Seller_ID") \
	.agg(
		sum("Total_Item_Value").alias("Total_Revenue"),
		countDistinct("Order_ID").alias("Total_Orders")
	) \
	.orderBy("Total_Revenue", ascending=False)

df_seller_stats.show()

spark.stop()