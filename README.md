# Task 1 — Apache Spark Standalone Cluster

Triển khai Spark Standalone Cluster bằng Docker thuần (không dùng Docker Compose), chạy Spark Job phân tích dữ liệu bán hàng thực tế.

---

## Kiến trúc

```
spark-network (Docker bridge)
├── spark-master      → Master Process + Driver
│     ports: 7077 (Spark), 8080 (UI), 4040 (App UI)
├── spark-worker-1    → Worker + Executor
│     ports: 8081 (Spark), 8091 (UI)
├── spark-worker-2    → Worker + Executor
│     ports: 8082 (Spark), 8092 (UI)
├── spark-worker-3    → Worker + Executor
│     ports: 8083 (Spark), 8093 (UI)
├── spark-worker-4    → Worker + Executor
│     ports: 8084 (Spark), 8094 (UI)
└── spark-worker-5    → Worker + Executor
      ports: 8085 (Spark), 8095 (UI)

Volume: C:\spark-data → /opt/spark/data (shared toàn cluster)
```

---

## Yêu cầu

- Docker Desktop đã cài và đang chạy
- Thư mục `C:\spark-data\` đã tạo sẵn
- File `heavy_sales_data.csv` đặt tại `C:\spark-data\`
- File `spark_heavy_job.py` đặt tại `C:\spark-data\`

---

## Khởi chạy Cluster

### Bước 1 — Tạo Docker Network

```powershell
docker network create --driver bridge spark-network
```

### Bước 2 — Tạo thư mục data

```powershell
New-Item -ItemType Directory -Force -Path C:\spark-data
```

### Bước 3 — Khởi động Master

```powershell
docker run -d `
  --name spark-master `
  --network spark-network `
  --hostname spark-master `
  -p 8080:8080 `
  -p 7077:7077 `
  -p 4040:4040 `
  -v C:\spark-data:/opt/spark/data `
  apache/spark:3.5.0 `
  /opt/spark/bin/spark-class org.apache.spark.deploy.master.Master `
  --host spark-master --port 7077 --webui-port 8080
```

### Bước 4 — Khởi động 5 Workers

```powershell
# Worker 1
docker run -d `
  --name spark-worker-1 `
  --network spark-network `
  --hostname spark-worker-1 `
  -p 8081:8081 -p 8091:8091 `
  -v C:\spark-data:/opt/spark/data `
  -e SPARK_LOCAL_IP=spark-worker-1 `
  apache/spark:3.5.0 `
  /opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker `
  spark://spark-master:7077 `
  --host spark-worker-1 --port 8081 `
  --cores 4 --memory 8G --webui-port 8091

# Worker 2
docker run -d `
  --name spark-worker-2 `
  --network spark-network `
  --hostname spark-worker-2 `
  -p 8082:8082 -p 8092:8092 `
  -v C:\spark-data:/opt/spark/data `
  -e SPARK_LOCAL_IP=spark-worker-2 `
  apache/spark:3.5.0 `
  /opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker `
  spark://spark-master:7077 `
  --host spark-worker-2 --port 8082 `
  --cores 4 --memory 8G --webui-port 8092

# Worker 3
docker run -d `
  --name spark-worker-3 `
  --network spark-network `
  --hostname spark-worker-3 `
  -p 8083:8083 -p 8093:8093 `
  -v C:\spark-data:/opt/spark/data `
  -e SPARK_LOCAL_IP=spark-worker-3 `
  apache/spark:3.5.0 `
  /opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker `
  spark://spark-master:7077 `
  --host spark-worker-3 --port 8083 `
  --cores 4 --memory 8G --webui-port 8093

# Worker 4
docker run -d `
  --name spark-worker-4 `
  --network spark-network `
  --hostname spark-worker-4 `
  -p 8084:8084 -p 8094:8094 `
  -v C:\spark-data:/opt/spark/data `
  -e SPARK_LOCAL_IP=spark-worker-4 `
  apache/spark:3.5.0 `
  /opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker `
  spark://spark-master:7077 `
  --host spark-worker-4 --port 8084 `
  --cores 4 --memory 8G --webui-port 8094

# Worker 5
docker run -d `
  --name spark-worker-5 `
  --network spark-network `
  --hostname spark-worker-5 `
  -p 8085:8085 -p 8095:8095 `
  -v C:\spark-data:/opt/spark/data `
  -e SPARK_LOCAL_IP=spark-worker-5 `
  apache/spark:3.5.0 `
  /opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker `
  spark://spark-master:7077 `
  --host spark-worker-5 --port 8085 `
  --cores 4 --memory 8G --webui-port 8095
```

### Bước 5 — Kiểm tra cluster

```powershell
# Tất cả containers đang chạy
docker ps --format "table {{.Names}}\t{{.Status}}"

# Kiểm tra Workers kết nối Master
# Mở http://localhost:8080 → thấy "Alive Workers: 5"
```

---

## Copy và Submit Spark Job

```powershell
# Copy file job vào Master
docker cp C:\spark-data\spark_heavy_job.py spark-master:/opt/spark/spark_heavy_job.py

# Submit job
docker exec spark-master `
  /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --deploy-mode client `
  --executor-cores 2 `
  --executor-memory 512m `
  /opt/spark/spark_heavy_job.py
```

---

## Spark UI

| URL | Xem gì | Khi nào |
|-----|--------|---------|
| http://localhost:8080 | Master UI — Workers, Apps | Luôn luôn |
| http://localhost:4040 | App UI — Jobs, Stages, Tasks | Khi job đang chạy |
| http://localhost:8091 | Worker 1 UI | Luôn luôn |
| http://localhost:8092 | Worker 2 UI | Luôn luôn |
| http://localhost:8093 | Worker 3 UI | Luôn luôn |
| http://localhost:8094 | Worker 4 UI | Luôn luôn |
| http://localhost:8095 | Worker 5 UI | Luôn luôn |

---

## Dừng Cluster

```powershell
# Dừng tất cả containers
docker stop spark-master spark-worker-1 spark-worker-2 spark-worker-3 spark-worker-4 spark-worker-5

# Xóa containers (nếu cần tạo lại)
docker rm spark-master spark-worker-1 spark-worker-2 spark-worker-3 spark-worker-4 spark-worker-5

# Xóa network (nếu cần)
docker network rm spark-network
```

---

## Khởi động lại (cluster đã tạo sẵn)

```powershell
docker start spark-master spark-worker-1 spark-worker-2 spark-worker-3 spark-worker-4 spark-worker-5
Start-Sleep -Seconds 15
docker ps --format "table {{.Names}}\t{{.Status}}"
```

---

## Kill job đang chạy (không restart cluster)

```powershell
# Cách 1: Spark UI → http://localhost:8080 → Running Applications → Kill

# Cách 2: Ctrl+C trong terminal đang chạy spark-submit

# Cách 3: Kill PID trong container
docker exec spark-master ps aux | grep spark-submit
docker exec spark-master kill -9 <PID>
```

---

## Mô tả Spark Job

**File:** `spark_heavy_job.py`  
**Dataset:** `heavy_sales_data.csv` (~100,000 dòng, ~10MB)

| Bước | Loại | Mô tả |
|------|------|-------|
| 1 | Action ẩn | `inferSchema=True` → Job 0 đọc vài dòng đầu |
| 2 | Action | `getNumPartitions()` → Job 1 đọc file, đếm partition (= 3) |
| 3 | Wide Transform | `repartition(12)` → Shuffle 0, chia lại 12 partitions |
| 4 | Narrow Transform | `filter(Electronics & price >= 200)` |
| 5 | Wide Transform | `groupBy(region, product).agg(...)` → Shuffle 1 |
| 6 | Wide Transform | `.sort(...)` → Shuffle 2 |
| 7 | Action | `show()` → Jobs 3, 4, 5 |
| 8 | Action | `coalesce(1).write.csv(...)` → Jobs 6-10 |

**Kết quả:** 20 dòng (5 regions × 4 products)  
**Output:** `/opt/spark/work-dir/heavy_analytics_output/`

---

## Cấu trúc thư mục

```
C:\spark-data\
├── heavy_sales_data.csv     ← Dataset đầu vào
└── spark_heavy_job.py       ← Spark Job

/opt/spark/work-dir/
└── heavy_analytics_output/
    ├── part-00000-xxx.csv   ← Kết quả
    └── _SUCCESS             ← Đánh dấu thành công
```

---

## Lấy kết quả về máy Windows

```powershell
docker cp spark-master:/opt/spark/work-dir/heavy_analytics_output/ C:\spark-data\output\
```

---

## Troubleshooting

| Lỗi | Nguyên nhân | Giải pháp |
|-----|-------------|-----------|
| `UnknownHostException: spark-master` | Thiếu `--network` hoặc `--hostname` | Xóa và tạo lại container với đủ tham số |
| `Initial job has not accepted any resources` | Workers hết memory hoặc mất kết nối | `docker restart` các workers, kiểm tra `localhost:8080` |
| `No such file or directory` | File CSV chưa có trong volume | Copy file vào `C:\spark-data\` |
| `Connection refused` tại 4040 | Port 4040 chưa map hoặc job chưa chạy | Thêm `-p 4040:4040` khi tạo Master |
| Workers không hiện ở 8080 | Chưa kết nối được Master | Kiểm tra `--network` và `spark://spark-master:7077` |
