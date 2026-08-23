"""
KỊCH BẢN 3: BROADCAST JOIN vs SORT MERGE JOIN
FILE: scenario3_broadcastjoin_BEFORE.py — CHƯA XỬ LÝ

Vấn đề: Tắt Broadcast Join → Spark dùng SortMergeJoin
  → Cả 2 bảng đều phải SHUFFLE qua network
  → Tốn network I/O + Disk I/O
  → Chậm hơn nhiều khi 1 bảng nhỏ

Quan sát trong UI:
  localhost:4040 → SQL tab → xem Physical Plan
  → Thấy "SortMergeJoin" thay vì "BroadcastHashJoin"
  → Shuffle Read/Write cả 2 bảng đều lớn
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import time

def main():
    spark = SparkSession.builder \
        .appName("[BEFORE] Scenario3 - SortMergeJoin") \
        .config("spark.sql.adaptive.enabled", "false") \
        .config("spark.sql.autoBroadcastJoinThreshold", "-1") \
        .getOrCreate()

    print("\n" + "="*60)
    print("  KỊCH BẢN 3 — BROADCAST JOIN (CHƯA XỬ LÝ)")
    print("  autoBroadcastJoinThreshold = -1 → TẮT broadcast")
    print("  → Dùng SortMergeJoin → cả 2 bảng shuffle!")
    print("="*60)

    csv_path    = "/opt/spark/data/heavy_sales_data.csv"
    product_path = "/opt/spark/data/products_dim.csv"

    df_sales    = spark.read.csv(csv_path,     header=True, inferSchema=True)
    df_products = spark.read.csv(product_path, header=True, inferSchema=True)

    print(f"\n[INFO] Sales table:   {df_sales.count():,} rows (LỚN)")
    print(f"[INFO] Products table: {df_products.count():,} rows (NHỎ)")
    print("\n[!] SortMergeJoin → CẢ 2 bảng phải shuffle!")
    print("[!] Mở localhost:4040 → SQL → xem Physical Plan → 'SortMergeJoin'\n")

    df_products_renamed = df_products.withColumnRenamed("category", "product_category")
    df_joined = df_sales.join(df_products_renamed, on="product", how="left") \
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

    output_dir = "/opt/spark/work-dir/scenario3_before_output"
    df_report.coalesce(1).write.mode("overwrite").csv(output_dir, header=True)
    print(f"\n[INFO] Output: {output_dir}")

    print("\n⏳ Giữ session 120s để xem UI...")
    time.sleep(2000)
    spark.stop()

if __name__ == "__main__":
    main()
