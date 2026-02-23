# scripts/transform.py

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ---------------------------------------------------------
# 1. Spark 세션 생성
# ---------------------------------------------------------
spark = SparkSession.builder \
    .appName("Delivery_Metrics_Analysis") \
    .master("spark://spark-master:7077") \
    .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

# ---------------------------------------------------------
# 2. 데이터 로드
# ---------------------------------------------------------
input_path = "s3a://raw/orders"
try:
    df = spark.read.parquet(input_path)
    print(">>> 원본 데이터 스키마:")
    df.printSchema()
except Exception as e:
    print(f"데이터 로드 실패 (아직 데이터가 없을 수 있음): {e}")
    spark.stop()
    exit(0)

# ---------------------------------------------------------
# 3. 데이터 전처리
# ---------------------------------------------------------
START_DATE = "2023-01-01"
END_DATE = "2024-12-31" # 기간 넉넉하게 수정
TARGET_N = 3
CANCEL_STATUS = "결제실패"

df_filtered = df.filter(
    (F.col("created_at") >= START_DATE) & 
    (F.col("created_at") <= f"{END_DATE} 23:59:59")
).withColumn("order_date", F.to_date("created_at"))

df_filtered.cache()
print(f">>> 분석 대상 데이터 건수: {df_filtered.count()} 건")

# ---------------------------------------------------------
# 4. 지표 계산
# ---------------------------------------------------------

# (1) 일별 주문 수
metric_daily_count = df_filtered.groupBy("order_date") \
    .agg(F.count("order_id").alias("total_orders")) \
    .orderBy("order_date")

# (2) 일별 취소율
metric_cancel_rate = df_filtered.groupBy("order_date") \
    .agg(
        F.count("order_id").alias("total_orders"),
        F.count(F.when(F.col("status") == CANCEL_STATUS, True)).alias("cancel_orders")
    ) \
    .withColumn("cancel_rate", F.round(F.col("cancel_orders") / F.col("total_orders"), 4)) \
    .select("order_date", "cancel_rate") \
    .orderBy("order_date")

# (3) 월별 MAU
metric_mau = df_filtered.withColumn("order_month", F.date_format("created_at", "yyyy-MM")) \
    .groupBy("order_month", "user_gender") \
    .agg(F.countDistinct("user_id").alias("mau")) \
    .orderBy("order_month", "user_gender")

# (4) 일별 매출
df_exploded = df_filtered.select("order_date", "order_id", F.explode("items").alias("item"))
metric_daily_revenue = df_exploded.withColumn("row_amount", F.col("item.qty") * F.col("item.unit_price")) \
    .groupBy("order_date") \
    .agg(F.sum("row_amount").alias("daily_revenue")) \
    .orderBy("order_date")

# (5) 카테고리 Top-N
metric_category_top_n = df_filtered.select("category", F.explode("items").alias("item")) \
    .withColumn("row_amount", F.col("item.qty") * F.col("item.unit_price")) \
    .groupBy("category") \
    .agg(F.sum("row_amount").alias("total_revenue")) \
    .orderBy(F.col("total_revenue").desc()) \
    .limit(TARGET_N)

# ---------------------------------------------------------
# 5. 저장 (MinIO /analytics 폴더)
# ---------------------------------------------------------
output_base = "s3a://raw/analytics"

def save_metric(df_metric, name):
    path = f"{output_base}/{name}"
    print(f"Saving {name} to {path}...")
    df_metric.write.mode("overwrite").parquet(path)

save_metric(metric_daily_count, "daily_order_count")
save_metric(metric_cancel_rate, "daily_cancel_rate")
save_metric(metric_mau, "monthly_mau_gender")
save_metric(metric_daily_revenue, "daily_revenue")
save_metric(metric_category_top_n, "category_top_n")

print(">>> 모든 지표 저장 완료!")
spark.stop()