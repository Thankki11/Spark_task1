"""
KỊCH BẢN 2: DATA SKEW
FILE: scenario2_skew_AFTER_salting.py — ĐÃ XỬ LÝ BẰNG SALTING

Kỹ thuật: Salting
  - Thêm 1 cột "salt" ngẫu nhiên (0 → N-1) vào key gốc
  - groupBy theo (region, product, salt) → chia nhỏ 1 key lớn thành N key nhỏ
  - Mỗi "sub-key" được xử lý bởi task riêng → không còn 1 task ôm hết data
  - Sau đó gộp lại (aggregate lần 2) để ra kết quả đúng như groupBy gốc
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import time

def main():
    spark = SparkSession.builder \
        .appName("[AFTER] Scenario2 - Data Skew Fixed with Salting") \
        .config("spark.sql.adaptive.enabled", "false") \
        .config("spark.sql.adaptive.skewJoin.enabled", "false") \
        .config("spark.sql.shuffle.partitions", "40") \
        .getOrCreate()

    print("\n" + "="*60)
    print("  KỊCH BẢN 2 — DATA SKEW (ĐÃ XỬ LÝ BẰNG SALTING)")
    print("="*60)

    csv_path = "/opt/spark/data/heavy_sales_data.csv"
    df = spark.read.csv(csv_path, header=True, inferSchema=True)
    df_with_revenue = df.withColumn(
        "total_revenue", F.col("quantity") * F.col("unit_price")
    )

    # ============ BƯỚC 1: THÊM SALT ============
    N_SALT = 10  # số "phần" chia nhỏ mỗi key lớn — chọn dựa trên độ skew thực tế
    df_salted = df_with_revenue.withColumn(
        "salt", (F.rand() * N_SALT).cast("int")
    )

    print(f"[!] Thêm salt (0-{N_SALT-1}) → 'East' bị chia thành {N_SALT} sub-key")
    print("[!] groupBy(region, product, salt) → mỗi sub-key có task riêng\n")

    # ============ BƯỚC 2: AGGREGATE LẦN 1 (theo salted key) ============
    df_partial = df_salted \
        .groupBy("region", "product", "salt") \
        .agg(
            F.count("transaction_id").alias("partial_orders"),
            F.sum("total_revenue").alias("partial_revenue"),
            F.sum("unit_price").alias("partial_price_sum"),   # để tính avg đúng ở bước 2
            F.count("unit_price").alias("partial_price_count")
        )

    # ============ BƯỚC 3: AGGREGATE LẦN 2 (gộp các salt lại thành key gốc) ============
    df_report = df_partial \
        .groupBy("region", "product") \
        .agg(
            F.sum("partial_orders").alias("total_orders"),
            F.sum("partial_revenue").alias("total_revenue"),
            (F.sum("partial_price_sum") / F.sum("partial_price_count")).alias("avg_price")
        ) \
        .sort(F.desc("total_revenue"))

    df_report.show(20, truncate=False)

    output_dir = "/opt/spark/work-dir/scenario2_after_salting_output"
    df_report.coalesce(1).write.mode("overwrite").csv(output_dir, header=True)
    print(f"\n[INFO] Output: {output_dir}")

    print("\n⏳ Giữ session 60000s để xem UI...")
    time.sleep(60000)
    spark.stop()

if __name__ == "__main__":
    main()