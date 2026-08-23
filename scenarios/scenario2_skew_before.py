"""
KỊCH BẢN 2: DATA SKEW
FILE: scenario2_skew_BEFORE.py — CHƯA XỬ LÝ

Vấn đề: Dữ liệu phân bố không đều
  - "East" chiếm ~40% tổng data
  - "Smartphone" chiếm ~20% tổng data
  → 1 Task nhận quá nhiều data, các Task khác idle
  → Task bị skew chạy mãi, cả Stage phải chờ nó

Quan sát trong UI:
  localhost:4040 → Stages → Tasks
  → 1 task có Duration cực lớn so với các task khác
  → 1 task có "Shuffle Read Size" cực lớn
  → Các task còn lại IDLE trong khi task skew đang chạy
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import time

def main():
    spark = SparkSession.builder \
        .appName("[BEFORE] Scenario2 - Data Skew") \
        .config("spark.sql.adaptive.enabled", "false") \
        .config("spark.sql.adaptive.skewJoin.enabled", "false") \
        .config("spark.sql.shuffle.partitions", "40") \
        .getOrCreate()

    print("\n" + "="*60)
    print("  KỊCH BẢN 2 — DATA SKEW (CHƯA XỬ LÝ)")
    print("  AQE skew fix = OFF → Task bị skew chạy mãi")
    print("="*60)
    print("""
  DỮ LIỆU ĐƯỢC THIẾT KẾ SKEW:
    region "East"       = ~40% tổng rows
    product "Smartphone" = ~20% tổng rows

  HẬU QUẢ:
    groupBy(region) → 1 task xử lý 40% data
    Các task khác xong nhanh → IDLE chờ task skew
    Stage duration = duration của task chậm nhất!
  """)

    csv_path = "/opt/spark/data/heavy_sales_data.csv"
    df = spark.read.csv(csv_path, header=True, inferSchema=True) #query 1 
    df_with_revenue = df.withColumn(
        "total_revenue", F.col("quantity") * F.col("unit_price")
    )

    print("\n[!] groupBy region → Task xử lý 'East' sẽ rất chậm!")
    print("[!] Mở localhost:4040 → Stages → Tasks → xem Duration từng task\n")

    df_report = df_with_revenue \
        .groupBy("region", "product") \
        .agg(
            F.count("transaction_id").alias("total_orders"),
            F.sum("total_revenue").alias("total_revenue"),
            F.avg("unit_price").alias("avg_price")
        ) \
        .sort(F.desc("total_revenue"))

    df_report.show(20, truncate=False) #query 2

    output_dir = "/opt/spark/work-dir/scenario2_before_output"
    
    df_report.coalesce(1).write.mode("overwrite").csv(output_dir, header=True) #query 3
    print(f"\n[INFO] Output: {output_dir}")
    print("\n⏳ Giữ session 60000s để xem UI...")
    time.sleep(60000)
    spark.stop()

if __name__ == "__main__":
    main()
