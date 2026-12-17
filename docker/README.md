# Hạ tầng Docker: Hadoop HDFS + Apache Spark + MongoDB (T1 – Nguyễn Huy Thanh)

| Dịch vụ | Ảnh | Cổng / Web UI | Vai trò |
|---|---|---|---|
| `namenode` | `bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8` | http://localhost:9870 , RPC `9000` | Quản lý metadata HDFS (cây thư mục, vị trí block) |
| `datanode` | `bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8` | http://localhost:9864 | Lưu block dữ liệu (block 128 MB, `replication=1` cho máy cá nhân) |
| `spark-master` | `steam-bigdata/spark:3.5.3` (build từ `apache/spark:3.5.3-scala2.12-java17-python3-ubuntu` + numpy) | http://localhost:8080 , `7077`, app UI `4040` | Điều phối Spark, nơi chạy `spark-submit` (driver) |
| `spark-worker` | như trên | http://localhost:8081 | Executor xử lý song song (mặc định 4 core, 6 GB) |
| `mongodb` | `mongo:7` | `27017` | NoSQL dùng cho benchmark so sánh với Spark/Parquet |

Thư mục gốc repo được mount vào `/opt/project` trong 2 container Spark ⇒ code sửa trên máy là chạy được ngay; metrics JSON ghi ra `docs/`.

## 1. Khởi động cụm (Docker Desktop trên Windows hoặc Linux)

```powershell
cd docker
docker compose up -d --build
docker compose ps
```
> Docker Desktop nên cấp ≥ 10 GB RAM (Settings → Resources). Có thể giảm tài nguyên worker:
> PowerShell: `$env:SPARK_WORKER_MEMORY="4g"` rồi chạy lại `docker compose up -d`.

## 2. Nạp dữ liệu Kaggle vào HDFS (`/steam/raw`)

Đặt 4 tệp Kaggle vào `data/raw/` (xem README gốc), sau đó:
```powershell
docker exec namenode bash /upload_to_hdfs.sh          # dữ liệu đầy đủ -> /steam/raw
docker exec namenode bash /upload_to_hdfs.sh sample   # bộ mẫu 10k dòng -> /steam_sample/raw
docker exec namenode hdfs dfs -ls -R /steam
```
Script tạo cấu trúc 3 tầng `/steam/raw`, `/steam/processed`, `/steam/output` và in thông tin block (`hdfs fsck`).

## 3. Chạy pipeline Spark trên cụm

```powershell
.\run_pipeline.ps1 -Docker        # Windows (từ thư mục gốc repo)
./run_pipeline.sh --docker          # Linux/macOS
```
Hoặc từng bước:
```bash
docker exec -w /opt/project spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  --driver-memory 4g --executor-memory 4g src/preprocess/preprocess.py \
  --input-base hdfs://namenode:9000/steam/raw --output-base hdfs://namenode:9000/steam/processed \
  --docs-dir /opt/project/docs/docker_run
```
Mọi script nhận `--input-base` / `--output-base` dạng `hdfs://...` hoặc đường dẫn cục bộ (`data/raw`, `data/processed`, `data/output`).

## 4. MongoDB cho benchmark
```bash
python src/benchmark/benchmark_spark_vs_mongo.py --mongo-uri mongodb://localhost:27017
```

## 5. Dừng cụm
```powershell
docker compose down        # giữ dữ liệu HDFS/Mongo trong volume
docker compose down -v     # xóa luôn volume
```
