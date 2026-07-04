"""
KỊCH BẢN 3: BROADCAST JOIN vs SORT MERGE JOIN
FILE: scenario3_broadcastjoin_AFTER.py — ĐÃ XỬ LÝ

Giải pháp:
  1. Tăng autoBroadcastJoinThreshold = 20MB
     → Bảng nhỏ < 20MB tự động được broadcast
  2. Hoặc dùng broadcast() hint tường minh
     → Chắc chắn dùng BroadcastHashJoin dù config thế nào

Kết quả mong đợi:
  Physical Plan: "BroadcastHashJoin" thay vì "SortMergeJoin"
  Chỉ bảng LỚN mới shuffle
  Bảng nhỏ được copy đến tất cả Executors (không shuffle)
  Nhanh hơn đáng kể
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import broadcast
import time

def main():
    spark = SparkSession.builder \
        .appName("[AFTER] Scenario3 - BroadcastHashJoin") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.autoBroadcastJoinThreshold", "20971520") \
        .getOrCreate()

    print("\n" + "="*60)
    print("  KỊCH BẢN 3 — BROADCAST JOIN (ĐÃ XỬ LÝ)")
    print("  autoBroadcastJoinThreshold = 20MB")
    print("  + dùng broadcast() hint tường minh")
    print("="*60)
    print("""
  FIX ÁP DỤNG:
    autoBroadcastJoinThreshold : -1 → 20MB
    broadcast() hint           : chỉ định rõ bảng nhỏ
    AQE                        : bật → tự chọn join strategy

  CƠ CHẾ BROADCAST JOIN:
    products_dim (20 rows) được copy đến TẤT CẢ executors
    → Mỗi executor có 1 bản copy trong RAM
    → Join tại chỗ, không cần shuffle bảng nhỏ
    → Chỉ bảng LỚN (sales) mới shuffle nếu cần
    """)

    csv_path     = "/opt/spark/data/heavy_sales_data.csv"
    product_path = "/opt/spark/data/products_dim.csv"

    df_sales    = spark.read.csv(csv_path,     header=True, inferSchema=True)
    df_products = spark.read.csv(product_path, header=True, inferSchema=True)

    print(f"[INFO] Sales table:    {df_sales.count():,} rows (LỚN → shuffle nếu cần)")
    print(f"[INFO] Products table: {df_products.count():,} rows (NHỎ → broadcast!)")
    print("\n[OK] BroadcastHashJoin → products_dim copy đến tất cả executors")
    print("[OK] Mở localhost:4040 → SQL → xem 'BroadcastHashJoin' trong Physical Plan\n")

    # broadcast() hint — tường minh chỉ định bảng nhỏ
    df_joined = df_sales.join(broadcast(df_products), on="product", how="left") \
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

    output_dir = "/opt/spark/work-dir/scenario3_after_output"
    df_report.coalesce(1).write.mode("overwrite").csv(output_dir, header=True)
    print(f"\n[INFO] Output: {output_dir}")

    print("\n⏳ Giữ session 120s để xem UI...")
    time.sleep(120)
    spark.stop()

if __name__ == "__main__":
    main()
