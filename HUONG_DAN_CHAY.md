# Hướng dẫn Cài đặt & Chạy Dự án — Steam Big Data Analytics (Nhóm 9)

Đồ án cuối kỳ môn **Thực hành Nhập môn Big Data** — Trường Đại học Công Thương TP.HCM (**HUIT**)  
Giảng viên hướng dẫn: **ThS. Trương Trung Tín** · Nhóm thực hiện: **Nhóm 9** (5 thành viên)

---

## Chọn cách chạy phù hợp

| Mục đích | Cần cài gì | Thời gian |
|---|---|---|
| **1. Chạy ngay Web Dashboard** (khuyên dùng để demo / chấm bài) | Chỉ cần Python 3.10+ (không cần Java, Spark hay tải 2,1 GB Kaggle) | ~2 phút |
| **2. Chạy thử toàn bộ Pipeline Big Data trên bộ mẫu 10.000 dòng** | Python 3.10–3.13 + Java 17 (Temurin JDK 17) | ~3–5 phút |
| **3. Chạy toàn bộ Pipeline trên dữ liệu Kaggle thật (41,15 triệu dòng)** | Python 3.10–3.13 + Java 17 + RAM ≥ 8 GB + tài khoản Kaggle | ~15–25 phút |
| **4. Chạy trên cụm Docker (HDFS + Spark + MongoDB)** | Docker Desktop (Windows/macOS) hoặc Docker Engine (Linux) | ~10 phút |

---

## Cách 1: Chạy nhanh Web Dashboard (Nhanh nhất, không cần Spark/Java)

Dashboard tự động tải và giải nén cơ sở dữ liệu đã xử lý (`steam_serving.db.gz`, 59,8 MB → 163 MB, đầy đủ **50.872 game** và **74.836 người dùng**) từ GitHub Release `v1.0-serving-data` ở lần khởi chạy đầu tiên (~4 giây).

### Trên Windows (PowerShell 5.1)
```powershell
git clone https://github.com/slyvie2702/steam-bigdata-analytics.git
cd steam-bigdata-analytics

py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

streamlit run streamlit_app.py
```

### Trên Linux / macOS
```bash
git clone https://github.com/slyvie2702/steam-bigdata-analytics.git
cd steam-bigdata-analytics

python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

streamlit run streamlit_app.py
```

Sau khi chạy, mở trình duyệt tại **`http://localhost:8501`**.  
> **Ghi chú:** Nếu PowerShell báo lỗi chặn chạy script khi kích hoạt `.venv`, chạy một lần:  
> `Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope CurrentUser`

---

## Cách 2: Chạy Pipeline PySpark trên máy cục bộ (`local[*]`)

### Bước 1: Cài môi trường đầy đủ (Python + Java 17)
1. Cài **Temurin JDK 17** (https://adoptium.net/) và thiết lập biến môi trường `JAVA_HOME`.
2. Cài thư viện đầy đủ cho pipeline:

**Windows (PowerShell 5.1):**
```powershell
.\.venv\Scripts\Activate.ps1
pip install -r requirements-pipeline.txt
```

**Linux / macOS:**
```bash
source .venv/bin/activate
pip install -r requirements-pipeline.txt
```

### Bước 2: Tải dữ liệu Kaggle
Đặt tệp `kaggle.json` vào `%USERPROFILE%\.kaggle\kaggle.json` (Windows) hoặc `~/.kaggle/kaggle.json` (Linux/macOS), sau đó chạy:
```bash
pip install kaggle
kaggle datasets download -d antonkozyriev/game-recommendations-on-steam -p data/raw --unzip
```
Thư mục `data/raw/` sau khi giải nén cần có 4 tệp: `games.csv`, `users.csv`, `recommendations.csv`, `games_metadata.json`.

### Bước 3: Chạy Pipeline

**Chạy nhanh trên bộ mẫu 10.000 dòng (khuyên dùng để kiểm tra máy):**
```powershell
# Windows (PowerShell 5.1)
.\run_pipeline.ps1 -Sample
```
```bash
# Linux / macOS
./run_pipeline.sh --sample
```

**Chạy trên toàn bộ 41,15 triệu dòng Kaggle:**
```powershell
# Windows (PowerShell 5.1)
.\run_pipeline.ps1
```
```bash
# Linux / macOS
./run_pipeline.sh
./run_pipeline.sh --with-benchmark   # Chạy thêm benchmark Spark/Parquet vs MongoDB
```

Thứ tự các bước trong pipeline:  
`preprocess` → `enrich_tags` (nếu có dữ liệu SteamSpy) → `eda` → `kmeans` → `als` → `export_serving` → `make_figures`.

---

## Cách 3: Chạy bằng Docker (HDFS + Spark + MongoDB)

Phù hợp khi cần kiểm chứng đầy đủ hạ tầng phân tán Hadoop HDFS + Apache Spark + MongoDB 7.

```powershell
# 1. Khởi động cụm container
cd docker
docker compose up -d --build

# 2. Nạp dữ liệu thô từ data/raw/ lên HDFS (/steam/raw/)
docker exec namenode bash /upload_to_hdfs.sh
cd ..

# 3. Chạy pipeline PySpark đọc/ghi trực tiếp trên HDFS
.\run_pipeline.ps1 -Docker
```

Các giao diện quản trị khi cụm Docker đang chạy:
- **HDFS NameNode UI:** `http://localhost:9870`
- **Spark Master UI:** `http://localhost:8080`
- **MongoDB:** `localhost:27017`

Xem thêm chi tiết cấu hình container tại [`docker/README.md`](docker/README.md).

---

## Cách 4: Kiểm thử tự động (Smoke Test)

Sau khi có `data/serving/steam_serving.db`, chạy kiểm thử nhanh để xác nhận đủ 29 bảng, các chỉ số KPI và giao diện Dashboard không lỗi:
```bash
python tests/smoke_test.py --db data/serving/steam_serving.db --docs-dir docs
```

---

## Triển khai Dashboard lên mạng (Online Hosting)

Repo đã được cấu hình sẵn để deploy miễn phí mà không cần đưa file DB 163 MB vào Git:
- **Render (Web Service — Free):**
  - Build Command: `pip install --upgrade pip && pip install -r requirements.txt`
  - Start Command: `streamlit run streamlit_app.py --server.port=$PORT --server.address=0.0.0.0 --server.headless=true`
- **Streamlit Community Cloud (`https://share.streamlit.io`):**
  - Repository: `slyvie2702/steam-bigdata-analytics` · Branch: `main` · Main file path: `streamlit_app.py`

---

## Xử lý lỗi thường gặp

| Triệu chứng | Nguyên nhân & Cách khắc phục |
|---|---|
| `JAVA_HOME is not set` khi chạy PySpark | Cài Temurin JDK 17, trỏ `JAVA_HOME` tới thư mục JDK và mở lại terminal. |
| PowerShell báo lỗi với `&&` | PowerShell 5.1 không hỗ trợ `&&`; hãy chạy từng dòng lệnh riêng như hướng dẫn trên. |
| Mở Dashboard lần đầu hơi chậm (~5 giây) | Lần đầu app tự tải `steam_serving.db.gz` (59,8 MB) từ GitHub Release và giải nén vào `data/serving/steam_serving.db`; từ lần sau mở tức thì. |
| Báo thiếu bộ nhớ (OOM) khi chạy toàn bộ 41M dòng trên máy 8 GB RAM | Đóng bớt trình duyệt, hoặc chạy chế độ mẫu (`-Sample` / `--sample`) để kiểm thử. |
