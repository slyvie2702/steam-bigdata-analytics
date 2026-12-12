# Hệ thống Phân tích Hành vi Người chơi & Gợi ý Game trên Steam (Hadoop HDFS & Apache Spark)

Đồ án môn **Dữ liệu lớn (Big Data)** — Trường Đại học Công Thương TP.HCM (**HUIT**)  
Thời gian triển khai Giai đoạn 2: **2 tuần (14 ngày)**

## 1. Thành viên nhóm (5 thành viên)

| STT | Họ và tên | MSSV | Vai trò chính | Nhánh Git đề xuất |
|---|---|---|---|---|
| 1 | **Nguyễn Huy Thanh** *(Nhóm trưởng)* | `2001230885` | Hạ tầng Big Data (Docker HDFS/Spark) & Tích hợp hệ thống | `feat/infra-thanh` |
| 2 | **Nguyễn Hữu Đạt** | `2001230159` | Tiền xử lý phân tán & Khám phá dữ liệu (PySpark & EDA) | `feat/preprocess-dat` |
| 3 | **Nguyễn Lê Đăng Khoa** | `2001230399` | Mô hình gợi ý game cá nhân hóa (Spark MLlib — ALS) | `feat/als-khoa` |
| 4 | **Phạm Nhật Minh** | `2001230513` | Mô hình phân cụm game thủ (Spark MLlib — K-Means) | `feat/kmeans-minh` |
| 5 | **Huỳnh Ngọc Phước** | `2001230698` | Trực quan hóa, App Demo (Streamlit) & Tổng hợp Báo cáo | `feat/dashboard-phuoc` |

## 2. Kiến trúc & Luồng phụ thuộc công việc

```mermaid
flowchart LR
    T1["T1-T2: Thanh<br/>Docker + HDFS /raw<br/>(Ngày 1-3)"] --> T3["T3-T4: Đạt<br/>PySpark sạch Parquet + EDA<br/>(Ngày 4-7)"]
    T3 --> T5["T5: Khoa (Song song)<br/>Huấn luyện ALS<br/>(Ngày 8-11)"]
    T3 --> T6["T6: Minh (Song song)<br/>Huấn luyện K-Means<br/>(Ngày 8-11)"]
    T3 --> T8["T8: Phước<br/>Nối Màn hình 1 (EDA)<br/>(Ngày 7-11)"]
    T5 --> T9["T9: Phước<br/>Nối Màn hình 2 & 3<br/>(Ngày 11-13)"]
    T6 --> T9
    T8 --> T9
    T5 --> T7["T7: Thanh<br/>Tích hợp pipeline<br/>(Ngày 8-12)"]
    T6 --> T7
    T7 --> T10["T10-T12: Cả nhóm<br/>Test Demo, Word & PPT<br/>(Ngày 13-14)"]
    T9 --> T10
```

## 3. Kế hoạch triển khai 2 tuần (Ai làm trước — Song song — Sau)

| Mốc thời gian | Luồng chính (Bắt buộc trước) | Luồng chạy song song (Không ngồi chờ) | Mốc bàn giao (Gate) |
|---|---|---|---|
| **Tuần 1 (Ngày 1–3)** | **Thanh (T1, T2):** Dựng cụm Docker HDFS + Spark; tải 4 tệp Kaggle nạp vào `/steam/raw/` và tạo bộ mẫu 10k dòng. | **Đạt (T3a):** Viết sẵn PySpark làm sạch trên mẫu 10k.<br/>**Khoa & Minh (T5a, T6a):** Viết khung ALS & K-Means.<br/>**Phước (T8a):** Dựng khung giao diện 3 tab Streamlit. | Cuối Ngày 3: Docker chạy ổn định, `/steam/raw/` đã có đủ 4 tệp Kaggle. |
| **Tuần 1 (Ngày 4–7)** | **Đạt (T3, T4):** Chạy PySpark trên toàn bộ `/steam/raw/`, tính `implicit_score`, lưu Parquet vào `/steam/processed/` & xuất `market_stats`. | **Thanh:** Quản lý repo Git & hướng dẫn chạy cụm.<br/>**Khoa & Minh:** Chốt lưới tham số (`rank`, `regParam`, `k`).<br/>**Phước:** Hoàn thiện biểu đồ Plotly chờ nạp dữ liệu EDA. | Cuối Ngày 7: Có đủ 3 bảng Parquet sạch trong `/steam/processed/` + bảng EDA. |
| **Tuần 2 (Ngày 8–11)** | **Khoa (T5 — ALS)** & **Minh (T6 — K-Means)** chạy **song song hoàn toàn** từ `/steam/processed/`, xuất kết quả ra `/steam/output/`. | **Phước (T8):** Ghép ngay dữ liệu EDA từ T4 vào Màn hình 1.<br/>**Thanh (T7):** Theo dõi tài nguyên Spark, tối ưu partition & tích hợp pipeline. | Cuối Ngày 11: Có `top_n_recommendations` & `user_clusters` + kết quả đánh giá. |
| **Tuần 2 (Ngày 12–14)** | **Phước (T9) & Thanh (T10):** Xuất lớp phục vụ gọn (SQLite/Parquet), hoàn thiện 3 màn hình Dashboard & kiểm thử toàn luồng demo. | **Cả 5 thành viên (T11, T12):** Mỗi bạn viết phần mình làm trong Word (mẫu HUIT) & PPT GĐ2; Phước tổng hợp & định dạng chung. | Cuối Ngày 14: Chốt Source Code + Word + PPT + Demo nộp Classroom. |

## 4. Ma trận phân rã & phụ thuộc công việc (T1 – T12)

| Mã | Nội dung công việc | Phụ trách | Thời gian | Phụ thuộc | Đầu ra bàn giao |
|---|---|---|---|---|---|
| `T1` | Dựng cụm Docker (Hadoop NameNode, DataNode, Spark Master, Worker) | Thanh | Ngày 1–2 | Không | `docker/docker-compose.yml` chạy OK, mở được Web UI HDFS & Spark |
| `T2` | Tải bộ Kaggle Steam & nạp vào `/steam/raw/`, tạo bộ mẫu 10k dòng | Thanh | Ngày 2–3 | `T1` | 4 tệp gốc trên `/steam/raw/` + bộ sample 10k trên Git |
| `T3a` | Viết & test trước script PySpark làm sạch trên mẫu 10k dòng | Đạt | Ngày 2–3 | `T2` (mẫu) | `src/preprocess/preprocess.py` chạy mượt trên mẫu nhỏ |
| `T3` | Chạy tiền xử lý toàn bộ dữ liệu HDFS, tính `implicit_score`, lưu Parquet | Đạt | Ngày 4–6 | `T2`, `T3a` | `/steam/processed/`: `recommendations_clean`, `users_features`, `games_enriched` |
| `T4` | Chạy Spark SQL tổng hợp thống kê thị trường Steam (EDA) | Đạt | Ngày 6–7 | `T3` | `/steam/output/market_stats.parquet` |
| `T5a` | Chuẩn bị khung code ALS & lưới tham số trên mẫu nhỏ | Khoa | Ngày 4–7 | `T2` (mẫu) | `src/models/als/train_als.py` |
| `T5` | Huấn luyện ALS toàn bộ dữ liệu, đánh giá RMSE/Top-K, fallback `tags` | Khoa | Ngày 8–11 | `T3`, `T5a` | `/steam/output/als_model` & `top_n_recommendations.parquet` |
| `T6a` | Chuẩn bị khung code K-Means + `StandardScaler` trên mẫu nhỏ | Minh | Ngày 4–7 | `T2` (mẫu) | `src/models/kmeans/train_kmeans.py` |
| `T6` | Huấn luyện K-Means, chọn `k` theo Elbow/Silhouette, gán nhãn cụm | Minh | Ngày 8–11 | `T3`, `T6a` | `/steam/output/kmeans_model` & `user_clusters.parquet` |
| `T7` | Tích hợp pipeline đầu cuối, tối ưu Spark & quản lý nhánh Git | Thanh | Ngày 8–12 | `T3`, `T5`, `T6` | Script chạy thông suốt `T3 → T4/T5/T6` |
| `T8` | Dựng khung Streamlit + nối trước Màn hình 1 (Tổng quan thị trường) | Phước | Ngày 3–11 | `T4` | `src/dashboard/` với Màn hình 1 chạy dữ liệu thật |
| `T9` | Xuất lớp phục vụ gọn (Parquet/SQLite) & nối Màn hình 2, 3 (Cụm + Gợi ý) | Phước | Ngày 11–13 | `T5`, `T6`, `T8` | App Demo hoàn chỉnh đủ 3 màn hình |
| `T10` | Kiểm thử toàn hệ thống, đo thời gian chạy, quay video backup demo | Thanh + Nhóm | Ngày 13 | `T7`, `T9` | Kịch bản demo 5 phút + video dự phòng |
| `T11` | Viết báo cáo Word (mẫu HUIT) & Slide PPT Giai đoạn 2 | Phước + Nhóm | Ngày 12–14 | `T4`, `T5`, `T6`, `T9` | File Word + File PPT hoàn chỉnh |
| `T12` | Rà soát rubric, đóng gói Source Code + Word + PPT nộp Classroom | Thanh + Phước | Ngày 14 | `T10`, `T11` | Gói nộp hoàn chỉnh trên Classroom |

## 5. Quy ước bàn giao dữ liệu (Handoff Schema)

| Tệp Parquet | Người tạo | Người nhận | Các cột bắt buộc |
|---|---|---|---|
| `/steam/processed/recommendations_clean.parquet` | Đạt (`T3`) | Khoa (`T5`) | `user_id`, `app_id`, `user_idx (int)`, `app_idx (int)`, `hours (float)`, `is_recommended (bool)`, `implicit_score (float)`, `year (int)` |
| `/steam/processed/users_features.parquet` | Đạt (`T3`) | Minh (`T6`) | `user_id`, `total_hours (float)`, `num_games (int)`, `num_reviews (int)`, `positive_ratio (float)` |
| `/steam/processed/games_enriched.parquet` | Đạt (`T3`) | Khoa (`T5`), Phước (`T8–9`) | `app_id`, `app_idx (int)`, `title (str)`, `release_year (int)`, `price_final (float)`, `positive_ratio (float)`, `tags (array<str>)` |
| `/steam/output/market_stats.parquet` | Đạt (`T4`) | Phước (`T8`) | Thống kê theo năm phát hành, top thể loại (`tags`), phân bố giá, tỷ lệ đánh giá tích cực |
| `/steam/output/top_n_recommendations.parquet` | Khoa (`T5`) | Phước (`T9`) | `user_id`, `rank (1..10)`, `app_id`, `predicted_score (float)`, `source ('ALS' | 'Fallback_Tags')` |
| `/steam/output/user_clusters.parquet` | Minh (`T6`) | Phước (`T9`) | `user_id`, `cluster_id (int)`, `cluster_name (str)`, `total_hours`, `num_games`, `positive_ratio` |

## 6. Cấu trúc thư mục dự án

```text
steam-bigdata-analytics/
├── docker/                 # T1: Cấu hình Docker Compose (Hadoop HDFS + Apache Spark)
├── data/
│   └── sample/             # T2: Bộ dữ liệu mẫu 10k dòng để dev song song
├── src/
│   ├── preprocess/         # T3-T4: PySpark tiền xử lý phân tán & EDA (Đạt)
│   ├── models/
│   │   ├── als/            # T5: Huấn luyện & đánh giá ALS (Khoa)
│   │   └── kmeans/         # T6: Huấn luyện & đánh giá K-Means (Minh)
│   └── dashboard/          # T8-T9: Ứng dụng Web Dashboard Streamlit + Plotly (Phước)
└── docs/
    └── PhanCong_ChiTiet_Nhom5_SteamBigData.docx
```

## 7. Nguồn dữ liệu
- Kaggle: [Game Recommendations on Steam](https://www.kaggle.com/datasets/antonkozyriev/game-recommendations-on-steam)
