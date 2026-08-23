"""
  KỊCH BẢN 5: CACHE / PERSIST
  FILE: scenario5_cache_BEFORE.py — CHƯA XỬ LÝ

  Vấn đề: Dùng cùng 1 DataFrame nhiều lần mà không cache
    → Mỗi Action trigger tính lại toàn bộ pipeline từ đầu
    → Đọc file CSV nhiều lần
    → Shuffle nhiều lần không cần thiết
    → Lãng phí tài nguyên

  Quan sát trong UI:
    localhost:4040 → Jobs → thấy nhiều jobs chạy lại cùng pipeline
    Mỗi Action (show, count, write) = 1 lần đọc file lại
  """
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.storagelevel import StorageLevel
import time

def main():
      spark = SparkSession.builder \
          .appName("[BEFORE] Scenario5 - No Cache") \
          .config("spark.sql.adaptive.enabled", "true") \
          .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "32MB") \
          .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
          .config("spark.task.maxFailures", "1") \
          .getOrCreate()

      print("\n" + "="*60)
      print("  KỊCH BẢN 5 — CACHE (CHƯA XỬ LÝ)")
      print("  Không cache → mỗi Action đọc lại file từ đầu!")
      print("="*60)
      print("""
    PIPELINE TÍNH LẠI 3 LẦN:
      Action 1: df_report.show()    → đọc file + shuffle lần 1
      Action 2: df_report.count()   → đọc file + shuffle lần 2
      Action 3: df_report.write()   → đọc file + shuffle lần 3
    """)

      csv_path = "/opt/spark/data/heavy_sales_data.csv"
      df = spark.read.csv(csv_path, header=True, inferSchema=True) #query 1

      df_with_revenue = df \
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
      

      print("[!] Action 1: show() → tính pipeline lần 1...")
      df_report.persist(StorageLevel.MEMORY_ONLY)
      df_report.show(10, truncate=False) #query 2

      print("\n[!] Action 2: count() → tính pipeline lần 2 (đọc file lại!)")
      total = df_report.count() #query 3
      print(f"    Total rows: {total}")

      print("\n[!] Action 3: write() → tính pipeline lần 3 (đọc file lần 3!)")
      output_dir = "/opt/spark/work-dir/scenario5_before_output"
      df_report.coalesce(1).write.mode("overwrite").csv(output_dir, header=True) #query 4

      df_report.unpersist()
      print(f"\n[INFO] Output: {output_dir}")
      print("[INFO] Mở localhost:4040 → Jobs → đếm số jobs (= 3 lần tính lại)")
      print("\n⏳ Giữ session 60000s để xem UI...")
      time.sleep(60000)
      spark.stop()

if __name__ == "__main__":
    main()
