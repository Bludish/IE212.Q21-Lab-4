from pyspark.sql import SparkSession
from pyspark.sql.functions import countDistinct

spark = SparkSession.builder.appName("Task2_Statistics").getOrCreate()

# Thêm tham số sep=";" để PySpark hiểu đúng cấu trúc file
df_customers = spark.read.csv("Customer_List.csv", header=True, inferSchema=True, sep=";")
df_orders = spark.read.csv("Orders.csv", header=True, inferSchema=True, sep=";")
df_order_items = spark.read.csv("Order_Items.csv", header=True, inferSchema=True, sep=";")

# Lưu ý: Tên cột ở đây cần khớp chính xác với tên trong header file csv (sau khi đã đọc đúng)
total_orders = df_orders.select(countDistinct("Order_ID")).collect()[0][0]
total_customers = df_customers.select(countDistinct("Customer_Trx_ID")).collect()[0][0]
total_sellers = df_order_items.select(countDistinct("Seller_ID")).collect()[0][0]

print(f"Tổng số đơn hàng: {total_orders}")
print(f"Số lượng khách hàng: {total_customers}")
print(f"Số lượng người bán: {total_sellers}")

spark.stop()