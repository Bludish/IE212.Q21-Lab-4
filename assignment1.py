from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Task1_ReadData").getOrCreate()

df_customers = spark.read.csv("Customer_List.csv", header=True, inferSchema=True)
df_orders = spark.read.csv("Orders.csv", header=True, inferSchema=True)
df_order_items = spark.read.csv("Order_Items.csv", header=True, inferSchema=True)
df_products = spark.read.csv("Products.csv", header=True, inferSchema=True)
df_order_reviews = spark.read.csv("Order_Reviews.csv", header=True, inferSchema=True)

df_customers.printSchema()
df_orders.printSchema()
df_order_items.printSchema()
df_products.printSchema()
df_order_reviews.printSchema()

spark.stop()