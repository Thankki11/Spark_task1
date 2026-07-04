"""
KỊCH BẢN 1: SPILL TO DISK
FILE: scenario1_spill_AFTER.py — ĐÃ XỬ LÝ

Giải pháp:
  1. Tăng executor-memory (512m → ít/không spill)
  2. Bật AQE coalesce → tự gộp partitions nhỏ
  3. Tăng spark.memory.fraction → dành nhiều RAM hơn cho Execution
  4. Giảm số partitions (repartition 20 → 10)

Kết quả mong đợi:
  Spill (Memory) = 0 hoặc rất nhỏ
  Spill (Disk) = 0
  Thời gian nhanh hơn đáng kể
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import time

def main():
    spark = SparkSession.builder \
        .appName("[AFTER] Scenario1 - Spill Fixed") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.executor.memory", "512m") \
        .config("spark.memory.fraction", "0.8") \
        .config("spark.memory.storageFraction", "0.3") \
        .config("spark.sql.shuffle.partitions", "10") \
        .getOrCreate()

    print("\n" + "="*60)
    print("  KỊCH BẢN 1 — SPILL TO DISK (ĐÃ XỬ LÝ)")
    print("  executor-memory = 512m + AQE + memory.fraction = 0.8")
    print("="*60)
    print("""
  FIX ÁP DỤNG:
    executor-memory    : 128m → 512m (tăng 4x)
    memory.fraction    : 0.6 → 0.8 (nhiều RAM hơn cho Spark)
    storageFraction    : 0.5 → 0.3 (ít cache hơn, nhiều cho Execution)
    shuffle.partitions : 20 → 10 (mỗi partition lớn hơn, ít overhead hơn)
    AQE coalesce       : bật → tự gộp partitions nhỏ
    """)

    csv_path = "/opt/spark/data/heavy_sales_data.csv"
    df = spark.read.csv(csv_path, header=True, inferSchema=True)

    df_partitioned = df.repartition(10)
    df_with_revenue = df_partitioned.withColumn(
        "total_revenue", F.col("quantity") * F.col("unit_price")
    )

    df_report = df_with_revenue \
        .groupBy("region", "product", "category") \
        .agg(
            F.count("transaction_id").alias("total_orders"),
            F.sum("total_revenue").alias("total_revenue"),
            F.avg("total_revenue").alias("avg_revenue"),
            F.countDistinct("customer_id").alias("unique_customers")
        ) \
        .sort(F.desc("total_revenue"))

    print("\n[OK] Job đang chạy với RAM đủ → KHÔNG spill")
    print("[OK] Quan sát: Spill = 0 tại localhost:4040\n")

    df_report.show(20, truncate=False)

    output_dir = "/opt/spark/work-dir/scenario1_after_output"
    df_report.coalesce(1).write.mode("overwrite").csv(output_dir, header=True)
    print(f"\n[INFO] Output: {output_dir}")

    print("\n⏳ Giữ session 120s để xem UI...")
    time.sleep(120)
    spark.stop()

if __name__ == "__main__":
    main()
