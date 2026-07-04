"""
KỊCH BẢN 4: SHUFFLE PARTITIONS
FILE: scenario4_shuffle_AFTER.py — ĐÃ XỬ LÝ

Giải pháp:
  1. Giảm shuffle.partitions xuống phù hợp cluster
     Công thức: shuffle.partitions = cores × 2-4
     Cluster có 20 cores → 40-80 partitions
  2. Bật AQE coalesce → tự động gộp partitions nhỏ
  3. Set advisoryPartitionSizeInBytes → target size mỗi partition

Kết quả mong đợi:
  Ít tasks hơn → ít overhead hơn
  Mỗi task xử lý data nhiều hơn = hiệu quả hơn
  Output: ít files hơn, mỗi file lớn hơn
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import time

def main():
    spark = SparkSession.builder \
        .appName("[AFTER] Scenario4 - Shuffle Partitions Tuned") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.shuffle.partitions", "40") \
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "64MB") \
        .getOrCreate()

    print("\n" + "="*60)
    print("  KỊCH BẢN 4 — SHUFFLE PARTITIONS (ĐÃ XỬ LÝ)")
    print("  shuffle.partitions = 40 (20 cores × 2)")
    print("  AQE coalesce = ON → tự gộp thêm")
    print("="*60)
    print("""
  FIX ÁP DỤNG:
    shuffle.partitions    : 200 → 40 (phù hợp 20 cores)
    AQE coalesce          : bật → gộp partition nhỏ tự động
    advisoryPartitionSize : 64MB → target size mỗi partition
    Công thức tính:
      shuffle.partitions = data_size_GB × 1000 / partition_size_MB
      VD: 2GB × 1000 / 64MB ≈ 32 → dùng 40
  """)

    csv_path = "/opt/spark/data/heavy_sales_data.csv"
    df = spark.read.csv(csv_path, header=True, inferSchema=True)

    df_with_revenue = df.withColumn(
        "total_revenue", F.col("quantity") * F.col("unit_price") *
        (1 - F.col("discount_pct") / 100)
    )

    print("[OK] groupBy → shuffle với 40 partitions phù hợp cluster")
    print("[OK] AQE sẽ coalesce thêm nếu data đủ nhỏ\n")

    df_report = df_with_revenue \
        .groupBy("region", "product", "payment_method") \
        .agg(
            F.count("transaction_id").alias("total_orders"),
            F.sum("total_revenue").alias("total_revenue"),
            F.avg("unit_price").alias("avg_price"),
            F.sum(F.when(F.col("is_returned") == 1, 1).otherwise(0)).alias("returns")
        ) \
        .sort(F.desc("total_revenue"))

    print(f"[INFO] Số partitions sau shuffle + AQE: {df_report.rdd.getNumPartitions()}")
    df_report.show(20, truncate=False)

    output_dir = "/opt/spark/work-dir/scenario4_after_output"
    df_report.write.mode("overwrite").csv(output_dir, header=True)
    print(f"\n[INFO] Output: {output_dir}")
    print("[INFO] So sánh số files tạo ra vs 200 files ở BEFORE")

    print("\n⏳ Giữ session 120s để xem UI...")
    time.sleep(120)
    spark.stop()

if __name__ == "__main__":
    main()
