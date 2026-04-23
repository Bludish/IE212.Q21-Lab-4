from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, count
from pyspark.sql.types import IntegerType

spark = SparkSession.builder.appName("Task5_ReviewStats").getOrCreate()

# Cập nhật: Thêm sep=";", escape='"', và multiLine=True để xử lý cột bình luận có chứa dấu chấm phẩy hoặc xuống dòng
df_order_reviews = spark.read.csv(
    "Order_Reviews.csv", 
    header=True, 
    inferSchema=True, 
    sep=";",
    escape='"', 
    multiLine=True
)

# Cập nhật: Ép kiểu cột Review_Score về Integer một cách an toàn để tránh lỗi string do lệch dòng.
# Nếu quá trình ép kiểu thất bại (không phải là số hợp lệ), nó sẽ trả về null và bị dropna lọc đi.
df_order_reviews = df_order_reviews.withColumn("Review_Score", df_order_reviews["Review_Score"].cast(IntegerType()))

df_cleaned_reviews = df_order_reviews.dropna(subset=["Review_Score"]) \
	.filter((df_order_reviews["Review_Score"] >= 1) & (df_order_reviews["Review_Score"] <= 5))

# Kiểm tra xem RDD có rỗng không để tránh lỗi khi không tính được trung bình
if df_cleaned_reviews.count() > 0:
    avg_score = df_cleaned_reviews.select(avg("Review_Score")).collect()[0][0]
    print(f"Điểm đánh giá trung bình: {avg_score}")

    df_score_distribution = df_cleaned_reviews.groupBy("Review_Score") \
        .agg(count("Review_ID").alias("Total_Reviews")) \
        .orderBy("Review_Score", ascending=False)

    df_score_distribution.show()
else:
    print("Dữ liệu sau khi làm sạch bị rỗng. Vui lòng kiểm tra lại cấu trúc file csv.")

spark.stop()