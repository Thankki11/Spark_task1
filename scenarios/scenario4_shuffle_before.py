"""
KỊCH BẢN 4: SHUFFLE PARTITIONS
FILE: scenario4_shuffle_BEFORE.py — CHƯA XỬ LÝ

Vấn đề: shuffle.partitions = 200 (mặc định)
  Cluster của bạn chỉ có 20 cores
  200 partitions >> 20 cores → overhead cực lớn:
    - 200 task tiny, mỗi task xử lý rất ít data
    - 200 file nhỏ được tạo ra khi ghi
    - Scheduler overhead: quản lý 200 tasks
    - Nhiều round trip network không cần thiết

Quan sát trong UI:
  localhost:4040 → Stages → thấy 200 tasks
  Mỗi task Duration rất ngắn (vài ms)
  → Task scheduling overhead > actual work!
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import time

def main():
    spark = SparkSession.builder \
        .appName("[BEFORE] Scenario4 - Too Many Shuffle Partitions") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.shuffle.partitions", "200") \
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "32MB") \
        .getOrCreate()

    print("\n" + "="*60)
    print("  KỊCH BẢN 4 — SHUFFLE PARTITIONS (CHƯA XỬ LÝ)")
    print("  shuffle.partitions = 200 (mặc định)")
    print("  Cluster chỉ có 20 cores → 200 tasks tiny!")
    print("="*60)
    print("""
  VẤN ĐỀ:
    200 shuffle partitions với 20 cores
    → Mỗi wave: 20 tasks chạy, 180 tasks chờ
    → 10 waves × overhead = chậm
    → Output: 200 file nhỏ xíu
    → Scheduler quản lý 200 tasks = overhead
  """)

    csv_path = "/opt/spark/data/heavy_sales_data.csv"
    df = spark.read.csv(csv_path, header=True, inferSchema=True) #job 0 + job 1

    df_with_revenue = df.withColumn(
        "total_revenue", F.col("quantity") * F.col("unit_price") *
        (1 - F.col("discount_pct") / 100)
    )

    print("[!] groupBy → shuffle với 200 partitions!")
    print("[!] localhost:4040 → Stages → đếm số Tasks (= 200)\n")

    df_report = df_with_revenue \
        .groupBy("region", "product", "payment_method") \
        .agg(
            F.count("transaction_id").alias("total_orders"),
            F.sum("total_revenue").alias("total_revenue"),
            F.avg("unit_price").alias("avg_price"),
            F.sum(F.when(F.col("is_returned") == 1, 1).otherwise(0)).alias("returns")
        )

    df_report.show(20, truncate=False) # job 2

    output_dir = "/opt/spark/work-dir/scenario4_before_output"

    df_report.write.mode("overwrite").csv(output_dir, header=True) # job 2
    print(f"\n[INFO] Output: {output_dir}")
    print("[INFO] Xem số files tạo ra = số partitions (200 files nhỏ!)")

    print("\n⏳ Giữ session 120s để xem UI...")
    time.sleep(2000)
    spark.stop()

if __name__ == "__main__":
    main()
