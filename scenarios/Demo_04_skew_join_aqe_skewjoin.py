"""
KỊCH BẢN 6: SKEW JOIN
FILE: scenario6_skewjoin_BEFORE.py — CHƯA XỬ LÝ

Vấn đề: Join sales (fact, 5GB) với products_dim (dim, nhỏ) theo "product"
  "Smartphone" chiếm ~20% tổng rows của sales table
  → Ép Sort-Merge Join (tắt broadcast dù bảng dim rất nhỏ)
  → Sau khi shuffle theo "product", partition "Smartphone" cực lớn
  → 1 task phải join 20% data với dòng dim tương ứng, task khác chờ

Quan sát trong UI:
  localhost:4040 → SQL → Physical Plan → thấy "SortMergeJoin",
  KHÔNG có "BroadcastHashJoin" dù products_dim chỉ ~20 rows
  → Stages → Tasks → 1 task Duration cực lớn so với các task còn lại
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import time

def main():
    spark = SparkSession.builder \
        .appName("[BEFORE] Scenario6 - Skew Join") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.enabled", "false") \
        .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "3") \
        .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "64MB") \
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "32MB") \
        .config("spark.sql.autoBroadcastJoinThreshold", "-1") \
        .getOrCreate()

    print("\n" + "="*60)
    print("  KỊCH BẢN 6 — SKEW JOIN (CHƯA XỬ LÝ)")
    print("  AQE = OFF, autoBroadcastJoinThreshold = -1 (ép Sort-Merge Join)")
    print("="*60)
    print("""
  VẤN ĐỀ:
    autoBroadcastJoinThreshold = -1
      → dù products_dim rất nhỏ (~20 rows), Spark KHÔNG được broadcast
      → buộc phải Sort-Merge Join → cả 2 bảng đều shuffle theo "product"

    "Smartphone" chiếm ~20% tổng rows của sales
      → sau shuffle, partition "Smartphone" >> các partition khác
      → task xử lý "Smartphone" chạy rất lâu, các task khác đã xong phải chờ
    """)

    csv_path     = "/opt/spark/data/heavy_sales_data.csv"
    product_path = "/opt/spark/data/products_dim.csv"

    df_sales    = spark.read.csv(csv_path,     header=True, inferSchema=True)
    df_products = spark.read.csv(product_path, header=True, inferSchema=True)

    print(f"[INFO] Sales table:    {df_sales.count():,} rows (LỚN, skew ở 'Smartphone')")
    print(f"[INFO] Products table: {df_products.count():,} rows (nhỏ nhưng BỊ ép Sort-Merge Join)")
    print("\n[!] Mở localhost:4040 → SQL → Physical Plan → xác nhận SortMergeJoin")
    print("[!] Stages → Tasks → tìm task Duration bất thường lớn\n")

    df_joined = df_sales.join(df_products, on="product", how="left") \
        .withColumn("total_revenue",
                    F.col("quantity") * F.col("unit_price") *
                    (1 - F.col("discount_pct") / 100))

    df_report = df_joined \
        .groupBy("region", "product", "category", "brand", "is_premium") \
        .agg(
            F.count("transaction_id").alias("total_orders"),
            F.sum("total_revenue").alias("total_revenue"),
            F.avg("unit_price").alias("avg_price")
        ) \
        .sort(F.desc("total_revenue"))

    df_report.show(20, truncate=False)

    output_dir = "/opt/spark/work-dir/scenario6_before_output"
    df_report.coalesce(1).write.mode("overwrite").csv(output_dir, header=True)
    print(f"\n[INFO] Output: {output_dir}")
    print("[INFO] Ghi lại: tổng Duration của Stage join, và Duration task lớn nhất")

    print("\n⏳ Giữ session 120s để xem UI...")
    time.sleep(120)
    spark.stop()

if __name__ == "__main__":
    main()