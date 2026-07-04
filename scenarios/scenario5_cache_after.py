"""
KỊCH BẢN 5: CACHE / PERSIST
FILE: scenario5_cache_AFTER.py — ĐÃ XỬ LÝ

Giải pháp:
  1. .cache() sau khi tính xong df_report lần đầu
     → Spark lưu kết quả vào RAM
     → Các Action tiếp theo đọc từ RAM, không tính lại
  2. Hoặc .persist(StorageLevel) để kiểm soát hơn:
     MEMORY_ONLY     → chỉ RAM (mặc định cache())
     MEMORY_AND_DISK → RAM + Disk nếu tràn
     DISK_ONLY       → chỉ Disk (RAM ít)
  3. Nhớ unpersist() sau khi dùng xong → giải phóng RAM

Kết quả mong đợi:
  localhost:4040 → Storage tab → thấy cached DataFrame
  Action 2, 3 chạy RẤT NHANH (đọc từ RAM)
  Ít Jobs hơn hoặc Jobs sau skip nhiều stages
"""
from re import S
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel
import time

def main():
    spark = SparkSession.builder \
        .appName("[AFTER] Scenario5 - With Cache") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.shuffle.partitions", "20") \
        .getOrCreate()

    print("\n" + "="*60)
    print("  KỊCH BẢN 5 — CACHE (ĐÃ XỬ LÝ)")
    print("  .cache() sau Action đầu tiên → RAM lưu kết quả")
    print("="*60)
    print("""
  FIX ÁP DỤNG:
    df_report.cache()       : lưu vào RAM sau Action 1
    persist(MEMORY_AND_DISK): fallback sang Disk nếu RAM đầy
    unpersist()             : giải phóng RAM sau khi dùng xong

  PIPELINE CHỈ TÍNH 1 LẦN:
    Action 1: show()  → tính + lưu vào RAM
    Action 2: count() → đọc từ RAM (cực nhanh!)
    Action 3: write() → đọc từ RAM (cực nhanh!)
  """)

    csv_path = "/opt/spark/data/heavy_sales_data.csv"
    df = spark.read.csv(csv_path, header=True, inferSchema=True)

    df_with_revenue = df \
        .repartition(12) \
        .withColumn("total_revenue",
                    F.col("quantity") * F.col("unit_price") *
                    (1 - F.col("discount_pct") / 100)) \
        .filter(F.col("category") == "Electronics")

    df_report = df_with_revenue \
        .groupBy("region", "product") \
        .agg(
            F.count("transaction_id").alias("total_orders"),
            F.sum("total_revenue").alias("total_revenue"),
            F.avg("unit_price").alias("avg_price")
        ) \
        .sort(F.desc("total_revenue"))

    # ── CACHE TRƯỚC KHI DÙNG NHIỀU LẦN ──────────────────
    df_report.cache() # Tương đương: df.persist(StorageLevel.MEMORY_ONLY)

    df_report.persist(StorageLevel.MEMORY_ONLY)
    df_report.persist(StorageLevel.MEMORY_ONLY_2)
    df_report.persist(StorageLevel.MEMORY_ONLY_SER)
    df_report.persist(StorageLevel.MEMORY_ONLY_SER_2)
    
    df_report.persist(StorageLevel.MEMORY_AND_DISK)
    df_report.persist(StorageLevel.MEMORY_AND_DISK_2)
    df_report.persist(StorageLevel.MEMORY_AND_DISK_SER)
    df_report.persist(StorageLevel.MEMORY_AND_DISK_SER_2)

    df_report.persist(StorageLevel.DISK_ONLY)
    df_report.persist(StorageLevel.DISK_ONLY_2)
    df_report.persist(StorageLevel.DISK_ONLY_3)
    df_report.persist(StorageLevel.OFF_HEAP)
    
    print("[OK] Action 1: show() → tính pipeline + LƯU VÀO RAM...")
    df_report.show(10, truncate=False)

    print("\n[OK] Action 2: count() → ĐỌC TỪ RAM (không tính lại!)")
    total = df_report.count()
    print(f"    Total rows: {total}")

    print("\n[OK] Action 3: write() → ĐỌC TỪ RAM (không tính lại!)")
    output_dir = "/opt/spark/work-dir/scenario5_after_output"
    df_report.coalesce(1).write.mode("overwrite").csv(output_dir, header=True)

    print(f"\n[INFO] Output: {output_dir}")
    print("[INFO] localhost:4040 → Storage tab → thấy cached DataFrame!")
    print("[INFO] localhost:4040 → Jobs → Action 2,3 chạy rất nhanh")

    # ── GIẢI PHÓNG RAM SAU KHI DÙNG XONG ────────────────
    df_report.unpersist()
    print("[OK] unpersist() → RAM được giải phóng")

    print("\n⏳ Giữ session 120s để xem UI...")
    time.sleep(120)
    spark.stop()

if __name__ == "__main__":
    main()
