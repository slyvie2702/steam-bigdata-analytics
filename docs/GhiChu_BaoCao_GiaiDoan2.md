# Ghi chú báo cáo Giai đoạn 2 — Hệ thống phân tích hành vi người chơi & gợi ý game trên Steam (Hadoop HDFS & Apache Spark)

> Tài liệu ghi lại **toàn bộ số liệu đã kiểm chứng** khi chạy pipeline trên **dữ liệu Kaggle thật** (không nhập tay):
> mọi con số dưới đây được lấy trực tiếp từ các file \`docs/metrics_*.json\` do chính script PySpark/benchmark sinh ra.
> Dùng làm nguồn cho báo cáo Word (mẫu HUIT) và slide PPT Giai đoạn 2.

**Nhóm:** Nguyễn Huy Thanh (2001230885, NT) · Nguyễn Hữu Đạt (2001230159) · Nguyễn Lê Đăng Khoa (2001230399) · Phạm Nhật Minh (2001230513) · Huỳnh Ngọc Phước (2001230698)

---

## 1. Môi trường thực nghiệm

| Hạng mục | Giá trị |
|---|---|
| Máy chạy | Linux (Debian 13), Intel Xeon, 8 lõi, RAM 15,6 GB |
| Java | OpenJDK 17.0.21 (Temurin) |
| Python | 3.13.5 |
| Apache Spark / PySpark | 3.5.10 (chế độ \`local[*]\`, driver memory 8–9 GB, \`spark.sql.shuffle.partitions=64\`) |
| Cụm Docker | Hadoop 3.2.1 (NameNode + DataNode, replication=1) + Spark 3.5.3 (Master + Worker) + MongoDB 7 — đã kiểm thử chạy pipeline bộ mẫu trên HDFS |
| MongoDB (benchmark) | 7.0.14, WiredTiger, cache 2 GB, bản portable |
| Dashboard | Streamlit 1.68 + Plotly, đọc SQLite serving DB |

## 2. Bộ dữ liệu (T2)

Nguồn: Kaggle *Game Recommendations on Steam* (\`antonkozyriev/game-recommendations-on-steam\`).

| Tệp | Dung lượng (bytes) | Dung lượng | Số dòng dữ liệu (không tính header) |
|---|---|---|---|
| \`recommendations.csv\` | 2.023.223.067 | 1.929,5 MB | 41.154.794 |
| \`users.csv\` | 193.068.018 | 184,1 MB | 14.306.064 |
| \`games.csv\` | 4.863.790 | 4,6 MB | 50.872 |
| \`games_metadata.json\` (JSON Lines) | 17.548.605 | 16,7 MB | 50.872 |
| **Tổng** | 2.238.703.480 | **2.135,0 MB** | |

- \`recommendations.csv\` gốc: 13.781.059 user phân biệt, 37.610 game phân biệt; ngày review từ 2010-10-15 đến 2022-12-31.
- **Bộ mẫu \`data/sample/\`** (commit lên Git, 4,8 MB): \`recommendations.csv\` 9.997 dòng (956 user, 1.730 game), \`games.csv\` 10.000 dòng, \`games_metadata.json\` 10.000 dòng, \`users.csv\` 956 dòng. Cách lấy mẫu (seed cố định): 2.000 game nhiều review nhất → chọn ngẫu nhiên user có ≥ 5 review → lấy toàn bộ review của họ đến ~10.000 dòng (\`src/tools/make_sample.py\`).

## 3. Kiểm tra chất lượng & tiền xử lý (T3 — \`src/preprocess/preprocess.py\`)

### 3.1. Kết quả kiểm tra chất lượng dữ liệu thô (\`docs/metrics_preprocess.json\`)

| Kiểm tra | Kết quả |
|---|---|
| Giá trị NULL ở mọi cột của 4 tệp | 0 |
| \`review_id\` trùng | 0 |
| Cặp \`(user_id, app_id)\` trùng | 21 cặp (42 dòng) |
| \`hours = 0\` | 176.329 |
| \`hours < 0\` | 0 |
| \`hours > 1000\` | 0 (dữ liệu bị chặn trên tự nhiên ở 1.000 h; 26 dòng = 1.000 h) |
| Review có \`app_id\` không có trong \`games.csv\` | 0 |
| User trong review không có trong \`users.csv\` | 0 |
| \`app_id\` trùng trong \`games.csv\` / \`user_id\` trùng trong \`users.csv\` | 0 / 0 |
| Game không có metadata | 0 |
| **Game có \`tags\` rỗng trong \`games_metadata.json\`** | **1.244** (xem 3.3) |
| Game có \`description\` rỗng | 10.373 (không dùng cho mô hình) |

Thống kê \`hours\` gốc: min 0 · P25 7,8 · **trung vị 27,3** · P75 99,2 · P90 304,1 · **P99 864,2** · max 1.000 · trung bình 100,6.

### 3.2. Các bước làm sạch và lý do

| Bước | Số dòng còn lại | Quyết định & lý do |
|---|---|---|
| Ban đầu | 41.154.794 | Đọc với lược đồ \`StructType\` tường minh (không inferSchema → không quét 2 lần) |
| Bỏ dòng thiếu khóa | 41.154.794 | Không có dòng thiếu |
| Lọc \`0 < hours ≤ 1000\` | 40.978.465 | Loại 176.329 dòng \`hours = 0\`: không thể hiện mức độ quan tâm (có thể chưa chơi/hoàn tiền), và \`log1p(0)=0\` làm điểm implicit = 0 |
| Giữ \`app_id\` hợp lệ | 40.978.465 | Không có app lạ |
| Khử trùng \`(user_id, app_id)\` | **40.978.444** | Giữ review mới nhất (date, review_id lớn nhất) — ALS cần mỗi cặp user–game một giá trị |
| **Tỷ lệ giữ lại** | **99,57%** | |

Đặc trưng tạo thêm:
- \`year\` = năm của \`date\` (dùng phân vùng Parquet).
- **\`implicit_score = log1p(hours) × (1,0 nếu is_recommended, ngược lại 0,2)\`**. Lý do \`log1p\`: phân bố giờ chơi lệch phải mạnh — skewness **2,75** → sau \`log1p\` còn **0,08** (gần đối xứng), kurtosis 7,74 → −0,74 (sau làm sạch). Lý do trọng số 0,2: ALS \`implicitPrefs=True\` coi điểm là độ tin cậy ≥ 0; review "không khuyến nghị" vẫn là tương tác nhưng mức hài lòng thấp. Kết quả: \`implicit_score\` ∈ [0,0191 ; 6,9088], trung bình 3,09, độ lệch chuẩn 1,80.
- \`user_idx\`, \`app_idx\`: chỉ số nguyên theo thứ tự tần suất giảm dần (idx 0 = user/game nhiều review nhất).
  **Sự cố & cách xử lý:** \`StringIndexer\` của Spark ML với ~13,76 triệu nhãn user gây \`Kryo buffer overflow\` rồi \`java.lang.OutOfMemoryError: Java heap space\` (driver 9 GB) vì bảng nhãn bị gom về driver. Nhóm dùng cách **tương đương về ngữ nghĩa và phân tán hoàn toàn**: đếm số review mỗi user → \`row_number()\` theo (số review giảm dần, user_id tăng dần) − 1. \`app_idx\` (37.528 nhãn) vẫn dùng \`pyspark.ml.feature.StringIndexer(stringOrderType='frequencyDesc')\`. Bảng ánh xạ lưu tại \`user_index_map.parquet\`, \`app_index_map.parquet\`, \`indexers/app_indexer\`.

### 3.3. Phát hiện quan trọng: thiếu tags ở các game lớn (và cách khắc phục)

Khi kiểm tra định tính gợi ý, nhóm thấy nhiều game nổi tiếng có \`tags = []\`. Kiểm tra lại tệp gốc: **1.244/50.872 game có \`"tags": []\`** trong \`games_metadata.json\`, trong đó có Team Fortress 2, Rust, CS:GO, Dota 2, Cyberpunk 2077, The Witcher 3, Fallout 4, Dark Souls III… — các game này chiếm **50,76% tổng số review**. Nếu bỏ qua, biểu đồ thể loại EDA, fallback cold-start theo tags và đánh giá độ hợp lý của gợi ý đều bị lệch.

Khắc phục (\`src/tools/fetch_steamspy_tags.py\` + \`src/preprocess/enrich_tags.py\`): lấy tags cộng đồng Steam (sắp theo số phiếu) từ API công khai **SteamSpy** cho đúng 1.244 app_id thiếu.
- Bổ sung được **856** game; còn **388** game không có tags ở cả hai nguồn (chủ yếu game ít/không có review).
- Tỷ lệ review nằm trên game không có tags: **50,765% → 0,12%**.
- Thêm cột \`tags_source\` (\`kaggle\` 49.628 · \`steamspy\` 856 · \`none\` 388). Dữ liệu cache: \`data/external/steamspy_tags_missing.json\`.
- Sau khi bổ sung: chạy lại EDA, dựng lại \`fallback_by_tag\`, tính lại gợi ý \`Fallback_Tags\`, baseline tags và kiểm tra định tính (\`src/models/als/refresh_fallback.py\`). **Mô hình ALS không cần huấn luyện lại** vì ALS chỉ học từ \`(user_idx, app_idx, implicit_score)\`.

### 3.4. Đầu ra Parquet (đúng Handoff Schema)

| Bảng | Số dòng | Cột chính |
|---|---|---|
| \`recommendations_clean.parquet\` (partition theo \`year\`) | 40.978.444 | \`user_id, app_id, user_idx, app_idx, hours, is_recommended, implicit_score, year\` (+ helpful, funny, date, review_id) |
| \`users_features.parquet\` | 13.760.373 | \`user_id, total_hours, num_games, num_reviews, positive_ratio\` (+ user_idx, avg_hours_per_game, active_years) |
| \`games_enriched.parquet\` | 50.872 | \`app_id, app_idx, title, release_year, price_final, positive_ratio, tags\` (+ user_reviews, rating, n_reviews_clean, avg_hours, tags_source…) |

Ghi chú \`users_features\`: \`total_hours\` = tổng giờ các game **đã review** (không phải toàn bộ thư viện); \`num_games\` = số sản phẩm sở hữu trên Steam (\`users.products\`, nếu nhỏ hơn số review thì lấy số review); \`num_reviews\` = số review sau làm sạch; \`positive_ratio\` = tỷ lệ review khuyến nghị.

Tóm tắt users_features: total_hours trung vị 115,1 / TB 300,9 / max 290.694; num_games trung vị 57 / TB 119,0 / max 32.214; num_reviews trung vị 1 / TB 2,98 / max 5.652; positive_ratio trung vị 1,0 / TB 0,869.

### 3.5. So sánh dung lượng lưu trữ CSV/JSON ↔ Parquet Snappy

| Bảng | Thô | Parquet | Nhận xét |
|---|---|---|---|
| recommendations | 1.929,5 MB (CSV) | **738,6 MB** | nhỏ hơn **2,61×** dù thêm 4 cột mới |
| users → users_features | 184,1 MB | 206,3 MB | lớn hơn vì lưu thêm chỉ số + 4 đặc trưng dạng float (user_id ngẫu nhiên khó nén) |
| games + metadata → games_enriched | 21,4 MB | 8,1 MB | nhỏ hơn 2,6× |
| 3 bảng chính | 2.135,0 MB (tổng thô) | 953,0 MB | |

→ Hình 7: \`docs/figures/fig07_storage_raw_vs_parquet.png\`

### 3.6. Thời gian chạy từng bước tiền xử lý (tổng **239,7 s**)

| Bước | Giây |
|---|---|
| 1. Đọc & thống kê dữ liệu thô | 39,02 |
| 2. Kiểm tra chất lượng | 50,85 |
| 3. Làm sạch recommendations | 28,62 |
| 4. Đánh chỉ số user/app | 32,34 |
| 5. Ghi recommendations_clean (partition year) | 30,94 |
| 6. Tổng hợp users_features | 52,66 |
| 7. games_enriched | 3,18 |

→ Hình 8: \`docs/figures/fig08_preprocess_runtime.png\`

## 4. EDA — Spark SQL (T4 — \`src/preprocess/eda.py\`, tổng 55,8 s)

KPI sau làm sạch: 50.872 game (37.528 game có review) · 13.760.373 user · 40.978.444 review · tỷ lệ khuyến nghị **85,90%** · tổng giờ chơi ghi nhận 4.140.260.976 h · TB 101,0 h/review · 470 tag phân biệt.

- **Game phát hành theo năm:** tăng mạnh từ 2014 (1.921) → 2018 (5.461) → 2022 (**7.265**); 2023 chỉ 3.425 vì dữ liệu kết thúc tháng 10/2023. Hình 1.
- **Review theo năm:** 2010: 12.061 → 2022: 9.556.633. Tỷ lệ khuyến nghị giảm từ 97,5% (2010) xuống ~81–82% (2017–2018) rồi ổn định ~85–88% (2019–2022). Hình 5.
- **Top tags theo số game:** Indie 28.228 · Singleplayer 23.233 · Action 22.417 · Adventure 20.620 · Casual 18.031 · Simulation 12.993 · 2D 11.581 · Strategy 11.342 · RPG ~10k. **Top tags theo số review:** Singleplayer, Action, Multiplayer, Adventure, Atmospheric, Co-op… Hình 2.
- **Giờ chơi:** review khuyến nghị có trung vị 30,6 h vs không khuyến nghị 11,6 h → giờ chơi có liên hệ với mức hài lòng, củng cố việc dùng hours làm implicit feedback. Hình 3.
- **Giá:** 9.105 game miễn phí; phần lớn game < 10 USD. Tỷ lệ khuyến nghị thấp nhất ở game miễn phí (80,2%), cao nhất ở phân khúc 20–30 USD (88,5%). Hình 4.
- **Độ thưa:** **55,0% user chỉ có 1 review** (7.566.915), 17,7% có 2 review → lý do lọc "active users" khi huấn luyện ALS. Hình 6.
- Game nhiều review nhất: Team Fortress 2 (319.460), Rust (270.670), Cyberpunk 2077 (226.413), CS:GO (219.716), Dota 2 (216.878).

Danh sách hình: \`docs/figures/fig01_games_by_year.png\`, \`fig02_top15_tags.png\`, \`fig03_hours_raw_vs_log1p.png\`, \`fig04_price_distribution.png\`, \`fig05_reviews_by_year.png\`, \`fig06_user_activity_sparsity.png\`.

## 5. Mô hình gợi ý ALS (T5 — \`src/models/als/train_als.py\`)

### 5.1. Lọc tập active
Quy tắc: giữ game có ≥ 10 review, sau đó user có ≥ 5 review (thực hành chuẩn để bỏ nhiễu cực thưa).

| | Toàn bộ | Sau lọc active |
|---|---|---|
| Số dòng | 40.978.444 | **22.259.816** (54,3%) |
| Số user | 13.760.373 | **1.902.222** |
| Số game | 37.528 | **30.923** |
| Mật độ ma trận | | 0,0378% |

### 5.2. Thiết kế đánh giá
- Chia ngẫu nhiên 80/20 (seed 42): train 17.806.090 · test 4.453.726 dòng.
- Đánh giá xếp hạng trên **20.000 user** lấy ngẫu nhiên từ tập test (có mặt trong train), 57.732 cặp test. Với mỗi user: lấy 200 ứng viên từ mô hình, **loại game đã có trong train**, giữ Top-10.
- Chỉ số: **HitRate@10** (tỷ lệ user có ≥ 1 game test trong Top-10), **Precision@10**, **Recall@10**, **NDCG@10**, **catalog coverage**; RMSE tính trên \`implicit_score\` và trên preference nhị phân (1 = có tương tác).
- Hai baseline: **Popularity** (10 game phổ biến nhất) và **Fallback_Tags** (theo thể loại trong lịch sử + độ phổ biến).

### 5.3. Kết quả so sánh cấu hình (\`docs/metrics_als.json\`)

| Mô hình | rank | regParam | alpha | RMSE (implicit) | RMSE (nhị phân) | HitRate@10 | Precision@10 | Recall@10 | NDCG@10 | Coverage | Thời gian fit (s) |
|---|---|---|---|---|---|---|---|---|---|---|---|
| Baseline Popularity | – | – | – | – | – | 0,11635 | 0,01260 | 0,05204 | 0,03218 | 0,00074 | – |
| Baseline Fallback_Tags (sau bổ sung tags) | – | – | – | – | – | 0,10400 | 0,01148 | 0,04392 | 0,02880 | 0,03282 | – |
| ALS | 10 | 0,1 | 1 | 3,22901 | 0,93454 | 0,14195 | 0,01576 | 0,06289 | 0,03968 | 0,00469 | 89,3 |
| **ALS (chọn)** | **20** | **0,1** | **10** | **3,06612** | **0,79911** | **0,14520** | **0,01629** | **0,06301** | **0,04100** | 0,01442 | 217,2 |
| ALS | 50 | 0,1 | 10 | 3,09088 | 0,81754 | 0,13350 | 0,01494 | 0,05843 | 0,03831 | 0,02564 | 650,7 |
| ALS | 20 | 0,05 | 40 | 3,30559 | 1,00000 | 0,00300 | 0,00031 | 0,00094 | 0,00064 | 0,00042 | 60,3 |

(Baseline Fallback_Tags trước khi bổ sung tags: HitRate@10 0,0623 · NDCG@10 0,01732 — sau bổ sung tăng lên 0,1040 / 0,0288.)

**Nhận xét:**
- Cấu hình tốt nhất **rank=20, regParam=0,1, alpha=10** (chọn theo NDCG@10): HitRate@10 cao hơn baseline Popularity **24,8%** (0,1452 vs 0,1164) và NDCG@10 cao hơn **27,4%** (0,0410 vs 0,0322), đồng thời coverage danh mục lớn hơn nhiều (1,44% vs 0,07%).
- rank=50 không tốt hơn rank=20 (có dấu hiệu quá khớp) và chậm gấp 3.
- alpha=40 làm mô hình suy biến (RMSE nhị phân = 1,0, HitRate ≈ 0): trọng số tin cậy quá lớn khiến bài toán tối ưu không hội tụ tốt → alpha cần nằm trong khoảng vừa phải.
- RMSE trên implicit_score cao (~3,07) là bình thường: ALS implicit dự đoán **mức ưa thích p ∈ {0,1}** chứ không hồi quy giá trị implicit_score (trung bình ~3,1). Vì vậy nhóm chọn mô hình theo chỉ số xếp hạng Top-10.
- Giá trị tuyệt đối của HitRate@10 (~14,5%) bị giới hạn bởi bản chất dữ liệu: mỗi user chỉ có trung bình ~2,9 cặp test, và việc loại game đã chơi khiến các game phổ biến (mà user thường đã chơi) không được tính.

→ Hình 9: \`docs/figures/fig09_als_comparison.png\`

### 5.4. Mô hình cuối & đầu ra
- Huấn luyện lại cấu hình tốt nhất trên toàn bộ tập active (22.259.816 dòng) → \`data/output/als_model/\` (1.902.222 user factors, 30.923 item factors).
- \`top_n_recommendations.parquet\`: **748.360 dòng / 74.836 user** — 70.000 user active (50.000 user nhiều review nhất + 20.000 user active ngẫu nhiên) nguồn \`ALS\` (700.000 dòng) và 4.836 user ít lịch sử nhận đủ gợi ý nguồn \`Fallback_Tags\` (48.360 dòng; lấy mẫu 10.000 user ít lịch sử nhưng chỉ 4.836 user có tags trong lịch sử để suy ra sở thích).
- Fallback cold-start: \`fallback_by_tag.parquet\` (top 100 game mỗi tag, 441+ tag) và \`fallback_popular.parquet\`; điểm phổ biến = Bayesian rating × log1p(số review), prior m = 50.
- Tổng thời gian T5: 1.680 s (~28 phút). Sự cố: lần chạy đầu với driver 10 GB bị hệ điều hành kill (OOM killer, RSS ~11,5 GB) do máy còn chạy dịch vụ khác; chạy lại với driver 9 GB thành công.

### 5.5. Kiểm tra định tính (sau khi bổ sung tags)

**User 161172** (18 review) — tags nổi bật: Action, Multiplayer, FPS, First-Person, Violent.
- Lịch sử (giờ chơi cao nhất): Halo: The Master Chief Collection (103,2 h), RimWorld (48,8), DARK SOULS III (48,6 — không khuyến nghị), Cruelty Squad (36,0), Yakuza 0 (27,0), Teardown (21,4), Intruder (20,0), Sven Co-op (17,0).
- Top-5 ALS: BeamNG.drive (Simulation/Driving), Dead by Daylight (Horror/Multiplayer), Scrap Mechanic (Sandbox/Multiplayer), People Playground (Sandbox/Physics), Team Fortress 2 (Hero Shooter/FPS/Multiplayer). → 4/5 gợi ý chung ít nhất một tag nổi bật.

**User 7524402** (22 review) — tags nổi bật: Multiplayer, Singleplayer, Free to Play, Simulation, Strategy.
- Lịch sử: Team Fortress 2 (606,8 h), Kerbal Space Program (461,1), Civilization VI (284,3), Garry's Mod (143,5), Undertale (123,9), Portal 2 (101,5), Game Dev Tycoon (64,3).
- Top-5 ALS: SCP: Secret Laboratory, Terraria, Counter-Strike: Source, Soundpad, Half-Life. → 4/5; các game sandbox/multiplayer/Valve phù hợp với TF2, Garry's Mod, Portal 2 trong lịch sử.

**User 12942992** (30 review) — tags nổi bật: Action, Indie, Multiplayer, RPG, Simulation.
- Lịch sử: Apex Legends (491,4 h), ELDEN RING (188,9), Kiwi Clicker (159,9), Hades (155,6), Salt and Sanctuary (36,7 — không khuyến nghị), Hellpoint (23,0), Watch_Dogs 2 (22,7), Terraria (19,8).
- Top-5 ALS: DARK SOULS III (Souls-like/RPG — rất khớp ELDEN RING, Hellpoint), Wallpaper Engine, Life is Strange - Episode 1, NieR:Automata (RPG), Monster Hunter: World (Action/Multiplayer). → 3/5.

**Độ nhất quán thể loại:** lưu ý chỉ số tự động "recommended_items = 200" trong \`genre_consistency_2000_users\` bị ảnh hưởng bởi cách lấy mẫu user ngẫu nhiên của lần refresh (không dùng để kết luận); đánh giá định tính dựa trên 3 user ở trên (4/5, 4/5, 3/5).

## 6. Phân cụm K-Means (T6 — \`src/models/kmeans/train_kmeans.py\`)

- Đầu vào: toàn bộ \`users_features.parquet\` — **13.760.373 user**.
- Đặc trưng: \`log1p(total_hours)\`, \`log1p(num_games)\`, \`log1p(num_reviews)\`, \`positive_ratio\` → \`VectorAssembler\` → \`StandardScaler(withMean, withStd)\`. Lý do log1p: ba biến đầu lệch phải rất mạnh.
- Silhouette tính bằng \`ClusteringEvaluator\` (squaredEuclidean); WSSSE = \`trainingCost\`.

| k | Silhouette | WSSSE | Kích thước cụm (giảm dần) | Cụm nhỏ nhất |
|---|---|---|---|---|
| 2 | 0,43447 | 39.842.787 | 9.476.939 / 4.283.434 | 31,1% |
| **3** | **0,54408** | 28.427.181 | 8.475.670 / 3.756.887 / 1.527.816 | 11,1% |
| 4 | 0,42374 | 23.295.607 | 4.841.401 / 4.285.027 / 3.175.590 / 1.458.355 | 10,6% |
| 5 | 0,43049 | 19.250.930 | 4.164.825 / 3.211.707 / 3.189.650 / 1.845.124 / 1.349.067 | 9,8% |
| 6 | 0,41677 | 17.246.360 | 3.053.995 / 3.033.468 / 2.744.199 / 2.650.123 / 1.302.297 / 976.291 | 7,1% |
| 7 | 0,40445 | 16.171.779 | 2.951.837 / 2.642.913 / 2.641.844 / 1.876.722 / 1.484.538 / 1.261.554 / 900.965 | 6,5% |

**Chọn k = 3**: Silhouette cao nhất (0,544), đường WSSSE có điểm gấp khúc rõ tại k = 3; không có cụm rỗng hay suy biến (cụm nhỏ nhất 11,1%). Tổng thời gian T6: 379,6 s.

### Chân dung cụm (đơn vị gốc)

| Cụm | Tên | Số user | % | Giờ chơi TB / trung vị | Số game TB / trung vị | Số review TB / trung vị | Tỷ lệ khuyến nghị TB |
|---|---|---|---|---|---|---|---|
| 0 | Casual Player — Người chơi giải trí | 8.475.670 | 61,6% | 151,2 / 61,6 | 69,9 / 38 | 1,30 / 1 | 0,997 |
| 2 | Active Reviewer — Người đánh giá tích cực | 3.756.887 | 27,3% | 700,8 / 502,1 | 239,9 / 139 | 7,37 / 4 | 0,883 |
| 1 | Critical Gamer — Game thủ khó tính | 1.527.816 | 11,1% | 147,7 / 47,4 | 94,3 / 52 | 1,47 / 1 | 0,126 |

Diễn giải:
- **Người chơi giải trí (61,6%)**: ít review (thường chỉ 1), hầu như luôn khuyến nghị, giờ chơi và thư viện trung bình → nhóm phổ thông hài lòng với game mình chơi.
- **Người đánh giá tích cực (27,3%)**: chơi nhiều giờ gấp ~8 lần (trung vị 502 h), sở hữu nhiều game, viết nhiều review, tỷ lệ khuyến nghị cao (88%) → nhóm gắn bó, có giá trị cho phân tích xu hướng.
- **Game thủ khó tính (11,1%)**: mức hoạt động tương tự nhóm giải trí nhưng tỷ lệ khuyến nghị rất thấp (TB 12,6%, trung vị 0) → nhóm hay đánh giá tiêu cực; hữu ích để phát hiện game gây thất vọng.
- Tên cụm được gán tự động bằng cách khớp tâm cụm (z-score) với các chân dung định nghĩa sẵn (\`PERSONAS\` trong code).

→ Hình 10 \`docs/figures/fig10_kmeans_silhouette_elbow.png\`, Hình 11 \`docs/figures/fig11_cluster_personas.png\`.

## 7. Lớp phục vụ & Dashboard (T7–T9)

- \`src/dashboard/export_serving.py\` → \`data/serving/steam_serving.db\` (**162,6 MB**, 41,8 s). DB lớn vì lưu lịch sử (tối đa 30 game/user) của 74.836 user phục vụ; không commit (đã gitignore).
- Bảng chính: games 50.872 · game_tags 600.961 · top_n 748.360 · serving_users 74.836 · user_history 1.704.389 · fallback_by_tag 39.618 + 16 bảng EDA + bảng K-Means/ALS.
- \`src/dashboard/app.py\` — 4 tab: (1) Tổng quan thị trường Steam, (2) Phân cụm hành vi game thủ, (3) Demo gợi ý (Mode A: User ID → cụm K-Means + lịch sử + Top-10 ALS + lọc thể loại; Mode B: cold-start theo 1–3 thể loại/game mẫu, lọc giá & tỷ lệ tích cực), (4) So sánh Spark/Parquet vs MongoDB.
- **Kiểm thử:** \`tests/smoke_test.py\` — toàn bộ **PASS (0 lỗi)** cho cả DB đầy đủ và DB bộ mẫu: integrity_check, đủ bảng, không NULL ở cột khóa, mọi game gợi ý có tên, ≤ 10 gợi ý/user, không trùng, không gợi ý lại game đã chơi, mọi user có nhãn cụm, chạy app bằng \`streamlit.testing\` cho mọi tab/chế độ (User ID hợp lệ, không tồn tại, không phải số, lọc thể loại, chọn từng cụm).
- Lỗi đã phát hiện & sửa nhờ smoke test: cột \`bin_start\` của histogram log1p bị lưu dạng chuỗi (do hàm \`round\` của Spark SQL trả Decimal) làm app lỗi \`can only concatenate str (not "float")\` → sửa kiểu sang DOUBLE trong \`eda.py\` và ép kiểu khi đọc trong app.

## 8. Benchmark Apache Spark + Parquet vs MongoDB (NoSQL document)

Script: \`src/benchmark/benchmark_spark_vs_mongo.py\` → \`docs/metrics_benchmark_nosql.json\` (bản sao \`docs/metrics_benchmark.json\`).

**Phương pháp:** cùng một tập con dữ liệu thật đã làm sạch (các review có \`review_id\` nhỏ nhất: 500.000 và 2.000.000 dòng) + toàn bộ 50.872 document \`games_enriched\` (kèm mảng tags) được nạp vào Parquet Snappy (Spark local[*]) và MongoDB 7.0.14 (WiredTiger). Mỗi truy vấn chạy 1 lần warm-up + 3 lần đo, lấy trung bình; **kết quả hai hệ thống được đối chiếu và khớp nhau 100%** (\`results_match = true\`). MongoDB có index: \`user_id\`, \`app_id\` trên recommendations; \`app_id\`, multikey \`(tags, positive_ratio)\` trên games. Spark đọc lại Parquet mỗi lần truy vấn, không cache. Không tính thời gian khởi động SparkSession/kết nối.

### 8.1. Nạp dữ liệu & dung lượng

| | 500.000 dòng | 2.000.000 dòng |
|---|---|---|
| Spark: CSV → Parquet (s) | 0,77 | 1,10 |
| MongoDB insert (s) | 3,82 | 15,09 |
| MongoDB tạo index (s) | 1,83 | 5,38 |
| CSV thô (MB) | 25,15 | 101,88 |
| Parquet Snappy (MB) | 6,81 | **26,36** |
| MongoDB data (MB) | 19,32 | 81,88 |
| MongoDB index (MB) | 12,44 | 49,18 |
| MongoDB tổng (MB) | 31,75 | **131,05** |

→ Parquet nhỏ nhất; MongoDB tốn thêm dung lượng cho index để phục vụ tra cứu nhanh.

### 8.2. Độ trễ truy vấn (ms, trung bình 3 lần)

| Truy vấn | 500k Spark | 500k Mongo | 2M Spark | 2M Mongo | Nhận xét (2M) |
|---|---|---|---|---|---|
| Q1 Point lookup: review của 1 user | 141,32 | 0,46 | 146,60 | **0,43** | MongoDB nhanh hơn **340,9×** (IXSCAN) |
| Q2 Lọc tag 'RPG' & positive_ratio ≥ 80 | 165,12 | 11,33 | 139,72 | **10,56** | MongoDB nhanh hơn **13,2×** (multikey index) |
| Q3 Group by app_id → top 20 | 177,27 | 269,73 | **173,11** | 1.023,01 | Spark nhanh hơn **5,9×** |
| Q4 Join recommendations ⋈ games → theo năm phát hành | 332,45 | 156,16 | **296,65** | 591,81 | Spark nhanh hơn **2,0×** |

**Xu hướng theo quy mô:** khi dữ liệu tăng 4× (500k → 2M), thời gian Spark gần như không đổi (song song, dạng cột), còn MongoDB ở Q3 tăng từ 270 ms lên 1.023 ms (~3,8×) và Q4 từ 156 ms lên 592 ms; ở 500k MongoDB còn thắng Q4 (2,1×) nhưng ở 2M thì Spark thắng.

**Kết luận kiến trúc:** Spark + HDFS/Parquet vượt trội cho xử lý batch, tổng hợp OLAP và join trên toàn bộ dữ liệu; MongoDB vượt trội cho tra cứu điểm theo user/game độ trễ thấp và truy vấn tài liệu bán cấu trúc. → **Kiến trúc lai**: HDFS + Parquet + Spark cho pipeline phân tích/huấn luyện; MongoDB (hoặc SQLite serving như bản demo hiện tại) cho lớp phục vụ ứng dụng.

→ Hình: \`docs/figures/benchmark_spark_vs_mongodb.png\`; Dashboard tab 4.

## 9. Hạ tầng Docker (T1) — kết quả kiểm thử

- \`docker/docker-compose.yml\`: namenode, datanode, spark-master, spark-worker, mongodb. Cổng host cấu hình qua \`docker/.env\`.
- Đã build ảnh \`steam-bigdata/spark:3.5.3\`, khởi động đủ 5 container (namenode healthy, datanode healthy, 1 live datanode).
- \`docker exec namenode bash /upload_to_hdfs.sh\` đã đẩy đủ 4 tệp (2,1 GB) vào \`/steam/raw\`; \`recommendations.csv\` = 16 block × 128 MB, replication=1, fsck HEALTHY.
- Chạy toàn bộ pipeline bộ mẫu bằng \`spark-submit --master spark://spark-master:7077\` đọc/ghi \`hdfs://namenode:9000/steam_sample/...\`: preprocess, enrich_tags, eda, kmeans, als, export_serving đều exit 0; serving DB sinh ra 10,1 MB.
- Lưu ý môi trường kiểm thử: máy có sẵn một cụm Hadoop khác chiếm cổng 9870/9000/9864 nên dùng cổng thay thế; sau khi khởi động lại Docker cần chờ NameNode thoát safe mode (~30 s) trước khi upload.

## 10. Kiểm thử pipeline

| Chế độ | Kết quả |
|---|---|
| \`./run_pipeline.sh --sample\` | exit 0 — preprocess 18 s, enrich tags 9 s, eda 13 s, kmeans 17 s, als 34 s, serving 11 s, figures 3 s |
| Dữ liệu đầy đủ (từng bước) | preprocess 239,7 s · enrich tags OK · eda 55,8 s · kmeans 379,6 s · als 1.680,0 s · serving 41,8 s — tất cả exit 0 |
| Docker + HDFS (bộ mẫu) | tất cả exit 0 |
| Streamlit headless cổng 8501 | HTTP 200 \`/\` và \`/_stcore/health\`, không exception |

## 11. Hạn chế & hướng phát triển
- \`hours\` bị chặn trên ở 1.000 h (đặc điểm bộ dữ liệu).
- ALS gặp cold-start với user/game mới → đã có fallback theo tags + độ phổ biến.
- Chỉ 4.836/10.000 user ít lịch sử được sinh sẵn gợi ý Fallback_Tags (các user còn lại không có tags trong lịch sử); Dashboard xử lý user ngoài serving set bằng chế độ cold-start theo thể loại.
- 388 game vẫn không có tags.
- Có thể thử thêm ALS rank/alpha chi tiết hơn, đánh giá theo thời gian (time-based split), hoặc dùng MongoDB làm serving layer thay SQLite.
