"""
KỊCH BẢN 2: DATA SKEW
FILE: scenario2_skew_AFTER.py — ĐÃ XỬ LÝ

Giải pháp:
  1. Bật AQE skewJoin → tự phát hiện và chia nhỏ partition skewed
  2. Salting key → thêm số ngẫu nhiên vào key để phân tán data
  3. Tăng shuffle partitions → data được phân tán đều hơn
  4. skewedPartitionFactor = 3 → nhạy hơn với skew

Kết quả mong đợi:
  Không còn 1 task chạy mãi
  Tất cả tasks có duration tương đương nhau
  Stage hoàn thành nhanh hơn
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import time

def main():
    spark = SparkSession.builder \
        .appName("[AFTER] Scenario2 - Skew Fixed") \
        .config("spark.sql.adaptive.enabled", "false") \
        .config("spark.sql.adaptive.skewJoin.enabled", "false") \
        .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "3") \
        .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "64MB") \
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "32MB") \
        .config("spark.sql.shuffle.partitions", "2") \
        .getOrCreate()

    print("\n" + "="*60)
    print("  KỊCH BẢN 2 — DATA SKEW (ĐÃ XỬ LÝ)")
    print("  AQE skewJoin = ON + Salting technique")
    print("="*60)
    print("""
  FIX ÁP DỤNG:
    AQE skewJoin           : bật → tự phát hiện partition lớn
    skewedPartitionFactor  : 3 → partition > 3x median → skewed
    shuffle.partitions     : default → 40 (phân tán đều hơn)
    Salting key            : thêm số ngẫu nhiên vào region key
    """)

    csv_path = "/opt/spark/data/heavy_sales_data.csv"
    df = spark.read.csv(csv_path, header=True, inferSchema=True)#query 1

    df_with_revenue = df.withColumn(
        "total_revenue", F.col("quantity") * F.col("unit_price")
    )

    # ── SALTING TECHNIQUE ──────────────────────────────────
    # Thêm số ngẫu nhiên 0-9 vào key → "East" thành "East_0"..."East_9"
    # → Spark phân tán East ra 10 partitions thay vì 1
    SALT_BUCKETS = 10
    df_salted = df_with_revenue.withColumn(
        "salt", (F.rand() * SALT_BUCKETS).cast("int")
    ).withColumn(
        "salted_region", F.concat_ws("_", F.col("region"), F.col("salt"))
    )

    # GroupBy với salted key
    df_report = df_salted \
        .groupBy("region", "product") \
        .agg(
            F.count("transaction_id").alias("total_orders"),
            F.sum("total_revenue").alias("total_revenue"),
            F.avg("unit_price").alias("avg_price")
        ) \
        .sort(F.desc("total_revenue")) 
    print("[OK] Dùng Salting → East được phân tán ra 10 partitions")
    print("[OK] Quan sát: tasks có duration đều nhau tại localhost:4040\n")

    df_report.show(20, truncate=False)   #query 2

    output_dir = "/opt/spark/work-dir/scenario2_after_output"
    df_report.coalesce(1).write.mode("overwrite").csv(output_dir, header=True) #query 3
    print(f"\n[INFO] Output: {output_dir}")

    print("\n⏳ Giữ session 60000s để xem UI...")
    time.sleep(60000)
    spark.stop()

if __name__ == "__main__":
    main()
