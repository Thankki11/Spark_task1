# spark_heavy_job.py
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import time

def main():
    # 1. KHỞI TẠO SPARK SESSION
    spark = SparkSession.builder \
        .appName("HeavyDataAnalyticsClusterLab") \
        .config("spark.sql.adaptive.enabled", "false") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "false") \
        .config("spark.task.maxFailures", "1") \
        .getOrCreate()
        

    csv_path = "/opt/spark/data/heavy_sales_data.csv"

    # 2. ĐỌC FILE CSV VÀ SOI PHÂN VÙNG BAN ĐẦU
    df = spark.read.csv(csv_path, header=True, inferSchema=True) # Job 0 : spark load xong mới xem cấu trúc file => Mục đích: biết tên cột, kiểu dữ liệu
    initial_partitions = df.rdd.getNumPartitions()   
    print(f"\n[INFO] Số Partition mặc định ban đầu: {initial_partitions}")

    # 3. CHỦ ĐỘNG REPARTITION
    df_partitioned = df.repartition(12) # chủ động chia lại 12 partition => Mục đích: chia lại số partition để tối ưu

    # Tạo cột tổng doanh thu
    df_with_revenue = df_partitioned.withColumn(
        "total_revenue", F.col("quantity") * F.col("price")
    )

    # 4. FILTER — Narrow Transformation
    df_filtered = df_with_revenue.filter(
        (F.col("category") == "Electronics") & (F.col("price") >= 200)
    )

    # 5. GROUP BY + AGGREGATION — Wide Transformation → SHUFFLE
    df_report = df_filtered.groupby("region", "product").agg(
        F.count("transaction_id").alias("total_transactions"),
        F.sum("quantity").alias("total_quantity_sold"),
        F.avg("total_revenue").alias("avg_revenue"),
        F.max("total_revenue").alias("max_revenue")
    ).sort("region", F.desc("total_quantity_sold"))

    # 6. ACTION — In kết quả
    df_report.show(truncate=False) 

    # 7. GHI RA FILE
    output_dir = "/opt/spark/work-dir/heavy_analytics_output"
    df_report.coalesce(1).write.mode("overwrite").csv(output_dir, header=True)      
    time.sleep(10000)   
    spark.stop()

if __name__ == "__main__":
    main()