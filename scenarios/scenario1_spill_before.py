"""
KỊCH BẢN 1: SPILL TO DISK
FILE: scenario1_spill_BEFORE.py — CHƯA XỬ LÝ

Vấn đề: executor-memory quá nhỏ (128m)
→ Execution Memory không đủ chứa Shuffle data
→ Spark buộc phải ghi tràn xuống Disk
→ Job cực chậm vì Disk I/O

Quan sát trong UI:
  localhost:4040 → Stages → cột "Spill (Memory)" và "Spill (Disk)" > 0
  localhost:4040 → Stages → Tasks → xem "Spill (Memory)" từng task
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import time

def main():
    spark = SparkSession.builder \
        .appName("[BEFORE] Scenario1 - Spill to Disk") \
        .config("spark.sql.adaptive.enabled", "false") \
        .config("spark.executor.memory", "128m") \
        .getOrCreate()

    print("\n" + "="*60)
    print("  KỊCH BẢN 1 — SPILL TO DISK (CHƯA XỬ LÝ)")
    print("  executor-memory = 128m → QUÁ NHỎ!")
    print("="*60)

    csv_path = "/opt/spark/data/heavy_sales_data.csv"
    df = spark.read.csv(csv_path, header=True, inferSchema=True)

    df_partitioned = df.repartition(20)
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

    print("\n[!] Job đang chạy với RAM cực ít → quan sát Spill tại localhost:4040")
    print("[!] Để ý cột: Spill (Memory) và Spill (Disk) trong tab Stages\n")

    df_report.show(20, truncate=False)

    output_dir = "/opt/spark/work-dir/scenario1_before_output"
    df_report.coalesce(1).write.mode("overwrite").csv(output_dir, header=True)
    print(f"\n[INFO] Output: {output_dir}")
    print("[INFO] Mở localhost:4040 → Stages → xem cột Spill!")

    print("\n⏳ Giữ session 120s để xem UI...")
    time.sleep(120)
    spark.stop()

if __name__ == "__main__":
    main()
