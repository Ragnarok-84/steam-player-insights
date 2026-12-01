# Steam Player Insights - Big Data Lambda Architecture

Hệ thống phân tích trải nghiệm người chơi game trên Steam theo **kiến trúc Lambda**. Chạy được trên một máy (Docker, dữ liệu file) và triển khai phân tán trên **Kubernetes**.

- Nhận dữ liệu từ Drive, chạy batch, streaming và dashboard: [quy trình tại mục 4](#4-quy-trình-xử-lý-và-chạy-code).
- Linux/WSL2, Conda/venv và HDFS local: [hướng dẫn chi tiết](docs/local_setup_guide.md).
- Mục lục toàn bộ tài liệu: [docs/README.md](docs/README.md). Tiến độ: [docs/BAO_CAO_TIEN_DO.md](docs/BAO_CAO_TIEN_DO.md), [docs/PLAN.md](docs/PLAN.md).
- Quyết định của nhóm: [docs/decisions.md](docs/decisions.md).
- Thu thập dữ liệu: [docs/collection_guide.md](docs/collection_guide.md).
- Kiến trúc chi tiết: [docs/architecture.md](docs/architecture.md).
- Triển khai cụm: [docs/deployment_guide.md](docs/deployment_guide.md).

---

## 1. Tổng quan kiến trúc

```
+---------------------------------------------------------------------------------------+
|                                    DATA SOURCES                                       |
|  Steam Store Reviews API | Steam Web API (CCU/AppList) | Steam Store AppDetails API |
+-------------------------------------------+-------------------------------------------+
                                            |
                                            v
+---------------------------------------------------------------------------------------+
|                               INGESTION & BUFFER LAYER                                |
|   Python Crawlers (K8s CronJobs, chia worker)  &  Replay JSONL (backfill / load test)  |
|                            Apache Kafka (Strimzi, KRaft, 3 node)                      |
|     Topics: steam.reviews.raw | steam.players.ccu | steam.games.meta | steam.alerts   |
+------------------------------------+-------------------------------------+------------+
                [Batch Pipeline]     |                                     | [Speed Pipeline]
                                     v                                     v
+-----------------------------------------------+ +-------------------------------------+
|                  BATCH LAYER (hằng ngày)      | |             SPEED LAYER             |
|  B1: Kafka -> HDFS Raw (/steam/raw)           | |  Spark Structured Streaming         |
|  B2: Raw JSON -> Parquet (/steam/clean)       | |  S1: cửa sổ 5m & 60m/5m, wm 10m     |
|  B5: Cảm xúc VADER, khía cạnh, TF-IDF         | |  S2: Review bombing (mean + 3σ)     |
|  B3: Thống kê ngày/tuần/tháng/thể loại        | |  S3: Đột biến CCU (±50%)            |
|  B4: Giờ chơi, bỏ game sớm, "đáng tiền"       | |                                     |
|  B6: Trending + tác động giảm giá             | |                                     |
|  B7: Baseline S2/S3, B8: K-Means, B9: LogReg  | |                                     |
|  Output: HDFS Curated (Hive) + ES batch views | |  Output: ES realtime views & alerts |
+-----------------------------------------------+ +-------------------------------------+
                                     \   merge_views: batch thay realtime  /
                                      v                                   v
+---------------------------------------------------------------------------------------+
|                               SERVING & PRESENTATION LAYER                            |
|  - Elasticsearch (ECK): 15 index batch_*, reviews_search, realtime, alerts            |
|  - Spark SQL + Hive Metastore (PostgreSQL): ad-hoc trên HDFS Parquet                  |
|  - Kibana D1-D4 · Grafana D5 (Prometheus) · Jupyter notebooks                         |
+---------------------------------------------------------------------------------------+
```

---

## 2. Cấu trúc thư mục

```
steam-player-insights/
├── pipeline.py                  # Điểm chạy chung mọi job (local/cluster): python pipeline.py <lệnh>
├── Makefile                     # Lối tắt gọi pipeline.py (Linux/WSL)
├── crawlers/                    # Steam reviews/appdetails/CCU/AppList, danh sách game từ Steam,
│                                #   replay JSONL -> Kafka, vòng phản hồi trending
├── processing/
│   ├── common/                  # SparkSession, đọc raw, ghi Parquet/Hive, ghi Elasticsearch, từ điển khía cạnh
│   ├── batch/                   # B1 ingest, B2 clean, B3 thống kê, B4 giờ chơi, B5 cảm xúc/TF-IDF,
│   │                            #   B6 trending, B7 baseline, B8 K-Means, B9 Logistic Regression cảm xúc
│   ├── streaming/               # S1 chỉ số review, S2 review bombing, S3 đột biến CCU
│   └── serving/merge_views.py   # Hợp nhất batch view / realtime view
├── storage/                     # Mapping 15 index ES, script thư mục HDFS, truy vấn Hive mẫu
├── dashboards/                  # Kibana D1–D4 (setup_kibana.py + NDJSON), Grafana D5 (JSON)
├── k8s/                         # Kafka (KRaft), HDFS, ES/Kibana, Hive, Spark jobs, crawler, monitoring
├── containers/                  # Dockerfile.spark, Dockerfile.crawler
├── scripts/                     # setup_cluster.sh, deploy_all.sh, teardown.sh
├── tests/                       # unit/, scalability/ (SC1–SC4), fault_tolerance/ (FT1–FT6), make_sample_data.py
├── notebooks/                   # 01 EDA, 02 cảm xúc & khía cạnh, 03 scalability & fault tolerance
└── docs/                        # tài liệu viết: mục lục docs/README.md, báo cáo tiến độ, kế hoạch, quyết định,
                                 #   kiến trúc, thu thập, cài đặt, triển khai, reports/
```

---

## 3. Dữ liệu

| Tầng | Vị trí (cụm · local) | Định dạng |
| --- | --- | --- |
| Kafka | `steam.reviews.raw` (6p), `steam.players.ccu` (3p), `steam.games.meta` (3p, compacted), `steam.alerts` (1p) | JSON |
| Raw | `/steam/raw/steam_{reviews_raw,players_ccu,games_meta}/dt=` · `data/raw/...` | JSON Lines gzip |
| Clean | `/steam/clean/{reviews,ccu,games,games_history,review_daily_counts}` · `data/lake/clean` | Parquet snappy |
| Curated | `/steam/curated/*` (bảng Hive `steam_analytics.*`) · `data/lake/curated` | Parquet |
| Serving | Elasticsearch, 15 index (xem `storage/elasticsearch/indices_mapping.json`) | |

**Dữ liệu đã đóng băng ngày 01/12/2026:** 1.000 game, thu từ 12/11 đến 26/11; nhóm không thu thêm ([decisions.md mục 10](docs/decisions.md#10-đóng-băng-dữ-liệu-2026-12-01)). Các lệnh crawl ở mục 4.3 giữ lại để tham khảo.

Raw dùng chung layout với output của crawler local, nên dữ liệu đã thu thập (giải nén vào `data/raw`) chạy được ngay, không cần Kafka. Cách lấy dữ liệu (tự crawl hoặc tải từ Drive): [mục 4.3](#43-lấy-dữ-liệu-tự-crawl-hoặc-tải-từ-google-drive).

---

## 4. Quy trình xử lý và chạy code

**Luồng phù hợp với cách nhóm đang làm:** một người crawl dữ liệu từ Steam (mục 4.3, cách A), nén gửi qua Google Drive → các thành viên tải về (mục 4.3, cách B) → chạy batch local → kiểm tra kết quả → làm notebook/dashboard → tích hợp lên cụm k3s/HDFS.

Các lệnh Bash bên dưới chạy tại **gốc repo**, trên Linux hoặc WSL2, trong cùng môi trường Python. Windows nên dùng terminal WSL2; phương án Docker/PowerShell nằm ở mục 4.9. Cấu hình local dùng để phát triển và kiểm tra logic; kiểm thử phân tán vẫn cần cụm nhiều node.

### 4.1. Chọn phần cần chạy

| Mục tiêu | Cần bật | Lệnh chính / hướng dẫn |
| --- | --- | --- |
| Tự crawl dữ liệu từ Steam | Python + `STEAM_API_KEY` | Mục 4.3, cách A |
| Tải dữ liệu từ Drive | Python | Mục 4.3, cách B |
| Xử lý raw | Python + Java + PySpark | `python pipeline.py --profile local batch` |
| Xem kết quả, làm báo cáo | Kết quả batch + Jupyter | Mục 4.5 |
| Thử streaming từ file | Python + Java + PySpark; chạy batch trước để có baseline | Mục 4.6 |
| Xem dashboard | Spark + Elasticsearch + Kibana | Mục 4.7 |
| Thử luồng Kafka | Kafka + Spark + Kafka connector | Mục 4.8 |
| Tích hợp phân tán | Cụm k3s, HDFS và các dịch vụ | Mục 5 |

**Nhận raw từ Drive thì chưa cần HDFS, Kafka hay B1.** HDFS là kho dùng chung khi chạy trên cụm; Kafka phục vụ luồng dữ liệu; B1 lấy dữ liệu từ Kafka xuống raw. Đã có file raw thì bắt đầu từ B2.

### 4.2. Chuẩn bị môi trường

Nếu đã có môi trường Conda của dự án:

```bash
conda activate steam-insights
```

Nếu chưa có, tạo môi trường Python 3.11 theo [hướng dẫn Conda/venv](docs/local_setup_guide.md#41-công-cụ-và-môi-trường-python), rồi cài thư viện tại gốc repo:

```bash
python -m pip install -r requirements.txt
python -m pip check
```

Kiểm tra trước khi xử lý:

```bash
python --version
java -version
python -c "import pyspark; print(pyspark.__version__)"
```

Dùng Python 3.11, JDK 17, PySpark 3.5.7 theo môi trường của repo. Không cần cài Hadoop để xử lý file local. Nếu chưa có `.env`, sao chép mẫu; giữ nguyên file cá nhân đã có:

```bash
if [ ! -f .env ]; then cp .env.example .env; fi
```

Đặt cấu hình local trong terminal đang dùng:

```bash
export SPARK_MASTER='local[2]'
export SPARK_DRIVER_MEMORY=2g
export SPARK_SHUFFLE_PARTITIONS=4
export PYSPARK_PYTHON="$(command -v python)"
export PYSPARK_DRIVER_PYTHON="$PYSPARK_PYTHON"
export WRITE_ES=0
export HIVE_METASTORE_URI_LOCAL=''
```

`local[2]` dùng hai luồng xử lý trên máy hiện tại; chưa phải Spark phân tán. Đây là cấu hình khởi đầu; nếu dữ liệu thật làm hết bộ nhớ, tăng bộ nhớ driver phù hợp RAM còn trống (ví dụ `export SPARK_DRIVER_MEMORY=4g`) rồi chạy lại. Xem log lỗi trước khi điều chỉnh.

`pipeline.py --profile local` đặt đường dẫn raw/clean/curated thành URI file local và tắt kết nối HDFS. Các module xử lý có nạp `.env`, nhưng biến đã `export` được ưu tiên. Lệnh `batch` không tự bật dịch vụ. Nếu mở terminal khác, kích hoạt lại môi trường và đặt lại các biến cần dùng.

### 4.3. Lấy dữ liệu: tự crawl hoặc tải từ Google Drive

Bộ dữ liệu hiện tại của nhóm (crawl ngày 12/11/2026): **100 game, 92.019 review, 100 snapshot CCU, metadata + tag + số review theo ngày cho cả 100 game; file nén khoảng 19 MB.** Chỉ dùng API chính thức của Steam (xem [docs/decisions.md](docs/decisions.md)).

| Bạn cần | Làm theo |
| --- | --- |
| Chỉ phân tích / chạy batch / làm dashboard | **Cách B**: tải từ Drive, không cần API key |
| Crawl thêm dữ liệu, chạy CCU định kỳ, thêm game | **Cách A**: tự crawl |

Sau khi có dữ liệu, cấu trúc thư mục phải là:

```text
data/
├── target_apps.json                  # 100 game: appid, nhóm (top_ccu/stratified), tầng số review
├── target_apps.json.manifest.json    # cách chọn, seed, thời điểm
├── crawler_state/reviews_v2/         # vị trí crawl review từng game (chỉ cần nếu crawl tiếp)
└── raw/
    ├── steam_reviews_raw/dt=YYYY-MM-DD/part-*.jsonl.gz
    ├── steam_players_ccu/dt=YYYY-MM-DD/part-*.jsonl.gz
    └── steam_games_meta/dt=YYYY-MM-DD/part-*.jsonl.gz   # appdetails + tag (store) + review theo ngày (histogram)
```

#### Cách A: tự crawl từ Steam

**A1. Cấu hình.** Cần môi trường Python ở mục 4.2 (chỉ crawl thì `python -m pip install -r requirements-crawler.txt` là đủ). Lấy Steam Web API key tại <https://steamcommunity.com/dev/apikey>; key chỉ dùng khi tạo danh sách game. Trong `.env`:

```dotenv
STEAM_API_KEY=<key của bạn>          # không commit, không gửi lên nhóm chat
TARGET_APP_LIST_PATH=data/target_apps.json
CURSOR_STATE_DIR=data/crawler_state
CRAWLER_OUTPUT_DIR=data/raw
CRAWLER_RATE_LIMIT_DELAY=1.5
CRAWLER_REVIEW_BATCHES=10             # tối đa 10 trang x 100 review mỗi game mỗi lượt
CRAWLER_REVIEW_DAYS=0                 # 0 = lấy toàn bộ lịch sử review
```

**A2. Danh sách game.** Để có số liệu khớp với cả nhóm, dùng `data/target_apps.json` có sẵn trong repo và bỏ qua bước này. Muốn tạo danh sách mới:

```bash
python -B -m crawlers.build_targets --limit 100 --top-ccu 20 --seed 42 --fresh
```

- 20 game top CCU lấy từ bảng most-played của Steam, dùng cho phần realtime và CCU.
- 80 game lấy mẫu ngẫu nhiên có seed, chia đều 4 tầng số review: 20–99, 100–999, 1k–9,9k, 10k+.
- Game chưa phát hành và game dưới 20 review bị loại. Lệnh chạy khoảng 30 giây.

Dùng `--fresh` cho danh sách mới đồng nghĩa với dùng `data/raw` và `data/crawler_state` mới. Không trộn với dữ liệu của danh sách cũ.

**A3. Crawl lượt đầu**, khoảng 20–35 phút cho 100 game:

```bash
python -u -B -m crawlers.collect_local --max-requests 2000
```

Mỗi game lấy: store (tag, tổng review) → metadata (giá, thể loại, …) → histogram (review theo ngày) → CCU → review. Tiến độ in ra màn hình. `Ctrl+C` dừng an toàn.

**A4. Kiểm tra kết quả:**

```bash
python -c "import json; r=json.load(open('data/raw/collection-worker-0.json')); print(r['status'], 'records', r['records'], 'failures', r['failures']); print(r['failed_sources'])"
```

`status` phải là `finished`. Nếu có `failures`, chạy lại đúng lệnh A3. Review không bị trùng; metadata/CCU chỉ có thêm một snapshot.

**A5. Crawl thêm, không trùng.** Luôn dùng cùng `data/crawler_state`. Mỗi lượt review chỉ lấy review mới kể từ lượt trước, rồi lấy tiếp review cũ từ chỗ đã dừng:

```bash
# Thêm review (game lớn có rất nhiều review, mỗi lượt lấy thêm tối đa 1.000 review/game)
python -u -B -m crawlers.collect_local --sources reviews --max-requests 1500

# Thêm game: mở rộng danh sách lên 300. 100 game cũ giữ nguyên, game mới không trùng
python -B -m crawlers.build_targets --limit 300 --top-ccu 30 --seed 43
python -u -B -m crawlers.collect_local --max-requests 5000
```

**A6. Thu định kỳ.** Steam không có API lịch sử CCU, nên cần chạy liên tục ít nhất 14 ngày mới tính được xu hướng CCU. Để một terminal chạy vòng lặp sau (WSL/Linux; máy phải bật):

```bash
i=0
while true; do
  src="ccu"                                                   # mỗi ~10 phút
  (( i % 3 == 0 ))   && src="$src reviews"                    # review mới mỗi ~30 phút
  # Vòng phản hồi: thêm tối đa 5 game đang lên mỗi ngày. Tắt khi cần giữ danh sách cố định (demo);
  # bật (bỏ dấu # ở dòng dưới) ở giai đoạn cuối trước bảo vệ.
  # (( i % 144 == 0 )) && python -B -m crawlers.update_targets_from_trending --top 5
  (( i % 144 == 0 )) && src="$src store metadata histogram"   # giá, tag, review theo ngày: hằng ngày
  python -u -B -m crawlers.collect_local --sources $src --review-pages 3 --max-requests 2000
  i=$((i+1)); sleep 600
done
```

Chỉ chạy **một** tiến trình crawl tại một thời điểm, trên **một** máy. Hai người cùng crawl và ghép dữ liệu sẽ làm lệch state. Trên cụm, dùng CronJob ở `k8s/crawlers/`.

**A7. Đóng gói gửi nhóm:**

```bash
tar -czf steam_data_$(date +%Y%m%d).tar.gz data/raw data/crawler_state/reviews_v2 data/target_apps.json data/target_apps.json.manifest.json
du -h steam_data_*.tar.gz
```

Tải file lên thư mục Drive của nhóm, kèm ngày crawl và số liệu ở A4. **Không** đưa `.env` vào gói.

Chi tiết từng endpoint, trường dữ liệu và cơ chế chống trùng: [docs/collection_guide.md](docs/collection_guide.md).

#### Cách B: tải từ Google Drive

**B1.** Tải file `steam_data_YYYYMMDD.tar.gz` mới nhất từ thư mục Drive của nhóm, đặt vào gốc repo.

**B2.** Nếu đã có `data/raw` cũ, đổi tên thư mục đó trước để không trộn hai bộ dữ liệu. Sau đó giải nén tại gốc repo:

```bash
[ -d data/raw ] && mv data/raw "data/raw_old_$(date +%Y%m%d%H%M)"
[ -d data/crawler_state/reviews_v2 ] && mv data/crawler_state/reviews_v2 "data/crawler_state/reviews_v2_old_$(date +%Y%m%d%H%M)"
tar -xzf steam_data_YYYYMMDD.tar.gz
```

File nén chứa sẵn đường dẫn `data/...`, nên giải nén **tại gốc repo**. Không giải nén bên trong `data/`, vì như vậy sẽ thành `data/data/raw`.

**B3. Kiểm tra:**

```bash
du -sh data/raw
find data/raw -type f -name '*.jsonl.gz' | wc -l
find data/raw -type f -name '*.jsonl.gz' -exec gzip -t {} +    # không in gì = file hợp lệ
python - <<'PY'
import gzip, glob, json
for topic in ("steam_reviews_raw", "steam_players_ccu", "steam_games_meta"):
    n = sum(1 for p in glob.glob(f"data/raw/{topic}/*/*.gz") for _ in gzip.open(p, "rt"))
    print(f"{topic:20s} {n:>8,} bản ghi")
print("game:", len(json.load(open("data/target_apps.json"))))
PY
```

Với bộ ngày 12/11/2026, kết quả phải là: 92.019 review, 100 CCU, 300 metadata (mỗi game 3 bản ghi: appdetails, store, histogram) và 100 game. Số khác đi nghĩa là tải hoặc giải nén chưa đủ.

**B4.** Chạy batch ở mục 4.4. Không cần API key.

Gói đã có `crawler_state`, nên người nhận cũng có thể crawl tiếp theo cách A5 mà không trùng. Điều kiện là từ thời điểm đó người này trở thành người crawl duy nhất của nhóm.

### 4.4. Chạy batch: raw → clean → curated

Nên thử trên dữ liệu mẫu trước, dùng đầu ra riêng với dữ liệu thật:

```bash
python tests/make_sample_data.py --out data/sample_raw
python pipeline.py --profile local batch --raw data/sample_raw --lake data/sample_lake
```

Sau khi mẫu chạy thành công, xử lý bộ dữ liệu thật đã nhận:

```bash
python pipeline.py --profile local batch --raw data/raw --lake data/lake
```

Lệnh lần lượt gọi các module sau; một job lỗi thì pipeline dừng:

| Thứ tự | Module trong `processing/batch/` | Chức năng | Đầu ra tiêu biểu |
| --- | --- | --- | --- |
| B2 | `b2_clean_raw.py` | Làm sạch, khử trùng review/CCU, chuẩn hóa metadata, gắn cờ review đáng ngờ | `clean/reviews` (phân vùng `ym=YYYY-MM`), `ccu` (`dt=`), `games`, `games_history` |
| B5 | `b5_aspect_sentiment.py` | Cảm xúc VADER, khía cạnh, từ khóa TF-IDF | `curated/review_sentiment`, `aspect_stats`, `keywords` |
| B3 | `b3_game_daily_stats.py` | Thống kê game theo ngày/tuần/tháng và nhóm game | `curated/game_daily_stats`, `game_period_stats`, `segment_stats`, `language_stats` |
| B4 | `b4_playtime_buckets.py` | Nhóm giờ chơi, review tiêu cực sớm, chỉ số đáng tiền | `curated/playtime_buckets`, `game_retention` |
| B6 | `b6_trending_games.py` | Tăng trưởng, xếp hạng trending, tác động giảm giá | `curated/trending`, `trending_top`, `event_impact` |
| B7 | `b7_baselines.py` | Mức bình thường để S2/S3 so sánh | `curated/review_baseline`, `ccu_baseline` |
| B8 | `b8_game_clusters.py` | Phân cụm K-Means các game có hồ sơ tương tự | `curated/game_clusters`, `cluster_profiles` |
| B9 | `b9_sentiment_classifier.py` | Logistic Regression (MLlib) dự đoán `voted_up` từ nội dung review, so với VADER trên cùng tập test | `curated/sentiment_model_metrics`, `sentiment_model_terms` |

B5 chạy trước B3 vì B3 dùng điểm cảm xúc. **`batch` không chạy B1.** Có thể chỉ chạy bước làm sạch hoặc bỏ phân cụm:

```bash
python pipeline.py --profile local b2 --raw data/raw --lake data/lake
python pipeline.py --profile local batch --raw data/raw --lake data/lake --skip b8 b9
```

Các job sau cần đầu ra của các job trước; không chạy từng job theo thứ tự tùy ý. B2–B8 tính lại từ nguồn và ghi đè/upsert đầu ra; dùng `--lake` khác nếu cần giữ kết quả một lần chạy để so sánh. Không chạy hai pipeline cùng ghi vào một thư mục lake.

### 4.5. Kiểm tra và đọc kết quả

Sau khi batch dữ liệu thật chạy thành công:

```text
data/lake/
├── clean/          # Dữ liệu đã chuẩn hóa, khử trùng (Parquet)
└── curated/        # Các bảng kết quả phân tích (Parquet)
```

Thư mục `checkpoints/` được dùng khi chạy B1 hoặc streaming. Chỉ có `data/sample_lake` chưa chứng minh bộ dữ liệu thật đã được xử lý.

Đọc thử một bảng tổng hợp nhỏ bằng pandas:

```bash
python - <<'PY'
import pandas as pd
stats = pd.read_parquet('data/lake/curated/game_daily_stats')
print('Số dòng thống kê game/ngày:', len(stats))
print(stats[['appid', 'dt', 'total_reviews', 'positive_ratio_percent']].head(10).to_string(index=False))
PY
```

Mỗi dòng ở đây là một game/ngày, không phải một review. Để khám phá dữ liệu và làm báo cáo:

```bash
export LAKE_DIR="$PWD/data/lake"
jupyter lab notebooks/
```

- `01_eda_raw_reviews.ipynb`: khối lượng, độ phủ game/ngôn ngữ, giờ chơi, review đáng ngờ.
- `02_sentiment_aspect_exploration.ipynb`: cảm xúc, khía cạnh, từ khóa, phân cụm.
- `03_scalability_fault_tolerance_analysis.ipynb`: đọc kết quả kiểm thử trong `tests/results/`; cần chạy kiểm thử trước.

Muốn xem kết quả mẫu thì đặt `LAKE_DIR="$PWD/data/sample_lake"` trước khi khởi động Jupyter. Notebook có thể nạp nhiều dữ liệu vào RAM; bắt đầu từ bảng tổng hợp nếu máy ít bộ nhớ.

Review lịch sử được crawl phân trang trực tiếp từ Steam; không nhập dataset bên ngoài và không bổ sung được lịch sử CCU. CCU chỉ có một vài snapshot/game thì chưa đủ để kết luận xu hướng hay bất thường nhiều ngày; cần thu tiếp theo lịch trong [hướng dẫn thu thập](docs/collection_guide.md).

### 4.6. Thử streaming từ file, chưa cần Kafka

Sau batch mẫu ở mục 4.4, thử S2 trên cùng raw và lake để dùng baseline từ B7:

```bash
python pipeline.py --profile local s2 --raw data/sample_raw --lake data/sample_lake -- --source file --max-files 100 --trigger '5 seconds'
```

- S1: thống kê số review và tỷ lệ tích cực theo cửa sổ thời gian.
- S2: cảnh báo nghi vấn review bombing.
- S3: cảnh báo CCU tăng/giảm bất thường.

Thay `s2` bằng `s1` hoặc `s3` để thử từng job, mỗi lần một job nếu máy ít RAM. Job chạy liên tục, dừng bằng `Ctrl+C`. Với `WRITE_ES=0`, không truyền `--es`, kết quả được in ra console; không có cảnh báo ở một micro-batch có thể chỉ là chưa đủ điều kiện phát hiện.

Checkpoint lưu tiến độ trong lake, nên chạy lại mặc định là tiếp tục. Muốn đọc lại từ đầu, dừng job và dùng một đường dẫn checkpoint mới, ví dụ thêm sau `--`: `--checkpoint "file://$PWD/data/sample_lake/checkpoints/s2_trial_02"`. Giữ nguyên lake để tiếp tục dùng baseline; không cần xóa toàn bộ checkpoints. Dữ liệu cũ có thể bị watermark loại bỏ khi thời gian sự kiện lệch nhau nhiều; nguồn file là cách thử logic, không phải luồng Steam đang phát sinh trực tiếp.

### 4.7. Bật Elasticsearch + Kibana để xem dashboard

Cần Docker Engine/Docker Desktop và Compose v2 đang hoạt động; Spark vẫn chạy trong môi trường Python ở host. Chỉ bật nhóm dashboard:

```bash
bash scripts/demo.sh up dashboard
```

Trong terminal Python đã cấu hình ở mục 4.2, đặt kết nối cho demo một máy không bật xác thực:

```bash
export ELASTICSEARCH_HOSTS='http://localhost:9200'
export ELASTICSEARCH_USER=''
export ELASTICSEARCH_PASSWORD=''
export KIBANA_HOST='http://localhost:5601'

bash scripts/demo.sh init-es
python pipeline.py kibana-setup
python pipeline.py --profile local batch --raw data/raw --lake data/lake --es
```

`init-es` tạo 15 index theo mapping demo (1 shard, 0 replica). `kibana-setup` tạo dashboard; `batch --es` chạy lại batch, ghi kết quả vào ES và hợp nhất view. Chỉ tạo index/dashboard thì chưa có dữ liệu. Có thể đổi raw/lake sang bộ mẫu để thử nhẹ trước. Lệnh `pipeline.py es-setup` dùng mapping chuẩn cho cụm; với Compose một ES node, dùng `init-es` như trên.

Mở <http://localhost:5601/app/dashboards> → Dashboards:

| Dashboard | Nội dung |
| --- | --- |
| D1 | Tổng quan thị trường |
| D2 | Chi tiết game; lọc bằng `appid:<id>` |
| D3 | Thời gian thực; cần chạy S1/S3 có ghi ES |
| D4 | Cảnh báo và trending; cảnh báo cần S2/S3 có ghi ES |

Để job streaming ghi ES, thêm `--es` trước dấu `--`, ví dụ:

```bash
python pipeline.py --profile local s2 --raw data/sample_raw --lake data/sample_lake --es -- --source file
```

Nếu dashboard trống, kiểm tra job đã ghi ES chưa, filter game và khoảng thời gian trên Kibana có chứa ngày dữ liệu không. Dừng dịch vụ sau buổi làm việc, giữ volume:

```bash
bash scripts/demo.sh stop dashboard
```

Grafana D5 theo dõi sức khỏe hạ tầng, không được bật trong nhóm Compose này; xem mục 5 khi triển khai monitoring trên cụm.

### 4.8. Tích hợp Kafka và B1 (sau khi luồng file đã chạy ổn)

Kafka nhận dữ liệu từ crawler/replay để B1 và các job streaming đọc độc lập. Để thử local:

```bash
bash scripts/demo.sh up streaming
export KAFKA_BOOTSTRAP_SERVERS='localhost:9092'
export SPARK_PACKAGES='org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7'
```

Kafka connector cần mạng để tải JAR lần đầu. Trong terminal này, khởi động S2 (dùng lake riêng cho checkpoint Kafka, đọc baseline đã tạo từ batch mẫu):

```bash
python pipeline.py --profile local s2 --lake data/kafka_demo_lake -- --source kafka --brokers localhost:9092 --starting-offsets earliest --curated "file://$PWD/data/sample_lake/curated"
```

Ở **terminal thứ hai**, kích hoạt cùng môi trường Python rồi replay một lượng nhỏ review mẫu:

```bash
export KAFKA_BOOTSTRAP_SERVERS='localhost:9092'
python pipeline.py replay -- --raw data/sample_raw --topics steam_reviews_raw --limit 2000 --rate 200 --retime
```

`--retime` đổi timestamp trên bản ghi gửi Kafka để mô phỏng sự kiện mới, không sửa file raw. Đây là dữ liệu replay phục vụ thử nghiệm. Có thể thêm `--es` cho S2 sau khi thiết lập kết nối ES như mục 4.7.

Nếu muốn kiểm tra B1 lấy dữ liệu Kafka xuống file local, chạy trong terminal có cấu hình Spark/Kafka ở trên (dừng S2 trước nếu cần nhường RAM):

```bash
python pipeline.py --profile local b1 --raw data/kafka_demo_raw --lake data/kafka_demo_lake -- --topic all --brokers localhost:9092
```

B1 ghi vào raw riêng và lưu offset để lần sau đọc tiếp. Không ghi replay vào `data/raw` gốc vì timestamp replay đã thay đổi. B1 không tự chạy batch; dữ liệu nhập từ Kafka có thể xử lý tiếp bằng `batch --raw data/kafka_demo_raw --lake data/kafka_demo_lake` khi đã có đủ các nguồn cần thiết.

Dừng job bằng `Ctrl+C`, rồi dừng Kafka khi không dùng:

```bash
bash scripts/demo.sh stop streaming
```

### 4.9. Phương án Docker cho Windows/PowerShell

Nếu không dùng môi trường Python trong WSL, có thể chạy Spark trong image của repo. Các lệnh sau là **PowerShell**, không trộn cú pháp với Bash ở trên:

```powershell
docker build -t steam-spark:dev -f containers/Dockerfile.spark .
docker run --rm -v "${PWD}:/opt/spark/work-dir" steam-spark:dev python3 tests/make_sample_data.py --out data/sample_raw
docker run --rm -v "${PWD}:/opt/spark/work-dir" steam-spark:dev python3 pipeline.py --profile local batch --raw data/sample_raw --lake data/sample_lake
```

Đổi thành `--raw data/raw --lake data/lake` để xử lý dữ liệu thật. Cấp đủ RAM cho Docker và driver; với khoảng một triệu review, hướng dẫn trước dùng Docker ≥ 8 GB và `-e SPARK_DRIVER_MEMORY=6g` (đặt trước tên image). Nhu cầu thực tế cần đo khi chạy. Container kết thúc nhưng kết quả vẫn nằm trong repo nhờ volume mount. Đây là phương án chạy local; cấu hình container gọi dịch vụ cần địa chỉ mạng phù hợp, không dùng `localhost` của host từ trong container.

### 4.10. Tra lệnh và xử lý lỗi thường gặp

| Lệnh | Công việc |
| --- | --- |
| `batch` | B2 → B5 → B3 → B4 → B6 → B7 → B8 → B9; `--es` ghi ES và merge; `--skip b8 b9` bỏ phân cụm và mô hình cảm xúc; `--compact` gộp raw trước B2 |
| `compact` | Gộp file raw nhỏ thành 1 file mỗi `<nguồn>/dt=` (`scripts/compact_raw.py`, chỉ raw local). Chạy sau khi crawl, trước B2 và trước khi upload HDFS; thử trước bằng `-- --dry-run` |
| `b1` … `b9`, `s1`, `s2`, `s3` | Chạy từng job; tham số riêng đặt sau `--` |
| `es-setup`, `kibana-setup`, `merge` | Tạo index chuẩn, tạo dashboard, hợp nhất batch/realtime |
| `inject` | Bơm tình huống demo có nhãn (`bombing`, `ccu-spike`) vào Kafka; batch tự loại các bản ghi này |
| `replay`, `crawl`, `applist`, `feedback` | Replay vào Kafka, crawl local, lấy danh sách app, thêm game đang lên trên bảng most-played của Steam vào danh sách theo dõi (chỉ thêm, không xoá) |

Tuỳ chọn chung: `--profile local|cluster`, `--raw`, `--lake`. Với profile `cluster`, đường dẫn kho lấy từ các biến `HDFS_*`; `--raw`/`--lake` của pipeline không thay thế cấu hình cụm. Muốn xem tham số một job, ví dụ: `python -m processing.batch.b2_clean_raw --help`. Makefile là lối tắt gọi pipeline, ví dụ `make batch`, `make s2 ARGS="--source file"`.

| Hiện tượng | Kiểm tra / cách xử lý |
| --- | --- |
| `No module named ...` | Đúng Conda/venv chưa; đã cài `requirements.txt` bằng Python của môi trường đó chưa |
| `JAVA_GATEWAY_EXITED` | Xem lỗi Java đầu tiên trong log, kiểm tra `java -version`, `JAVA_HOME` và biến Spark; đây là lỗi khởi tạo Spark, chưa xác định được lỗi xử lý dữ liệu |
| Không thấy raw / sai filesystem | Kiểm tra cấu trúc mục 4.3, chạy rõ `--profile local`, truyền thư mục gốc `--raw data/raw` |
| Job lỗi vì thiếu bảng đầu vào | Chạy đúng thứ tự batch; đọc log job đầu tiên thất bại |
| Spark bị hết bộ nhớ | Giảm tải dịch vụ đang bật, kiểm tra RAM và tăng driver memory trong khả năng máy |
| Lỗi kết nối ES khi chỉ muốn tạo Parquet | Đặt `export WRITE_ES=0`, không truyền `--es` |
| Streaming không đọc lại file/message | Job nhớ tiến độ trong checkpoint; dùng checkpoint mới cho lượt thử mới, Kafka `starting-offsets` chỉ áp dụng khi chưa có checkpoint |

Muốn thu thêm dữ liệu/API key: làm theo [docs/collection_guide.md](docs/collection_guide.md). Không cần API key để xử lý bộ raw đã nhận.

### 4.11. Demo toàn hệ thống trên một máy (dữ liệu thật 100 game)

Toàn bộ luồng dưới đây đã chạy thử ngày 12/11/2026 trên WSL2 với 8 GB RAM: Steam → Kafka → Spark (batch + streaming) → Elasticsearch → Kibana. Cần Docker Desktop bật WSL Integration (mục 4.7) và dữ liệu ở `data/raw` (mục 4.3). Mở **một terminal**, kích hoạt môi trường Python, đứng ở gốc repo.

**Bước 1. Dịch vụ và biến môi trường** (lần đầu tải image khoảng 4 GB):

```bash
bash scripts/demo.sh up streaming      # Kafka + 4 topic
bash scripts/demo.sh up dashboard      # Elasticsearch + Kibana
bash scripts/demo.sh init-es           # 15 index

export SPARK_MASTER='local[4]' SPARK_DRIVER_MEMORY=2g SPARK_SHUFFLE_PARTITIONS=8 WRITE_ES=0 HIVE_METASTORE_URI_LOCAL=''
export PYSPARK_PYTHON="$(command -v python)" PYSPARK_DRIVER_PYTHON="$(command -v python)"
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export ELASTICSEARCH_HOSTS=http://localhost:9200 ELASTICSEARCH_USER='' ELASTICSEARCH_PASSWORD='' KIBANA_HOST=http://localhost:5601
```

**Bước 2. Batch layer → ES + dashboard** (khoảng 12 phút; B5 phân tích cảm xúc chậm nhất):

```bash
python pipeline.py kibana-setup
python pipeline.py --profile local batch --raw data/raw --lake data/lake --es
```

Mở <http://localhost:5601/app/dashboards>: **D1** tổng quan, **D2** chi tiết game (gõ `appid:730` vào ô tìm kiếm), **D4** trending. Lệnh `batch --es` tự chạy bước hợp nhất (merge) ở cuối.

**Bước 3. Speed layer S1–S3** (chạy nền, log ở `data/logs/`):

```bash
bash scripts/demo.sh stream-start --reset   # --reset: đọc lại Kafka từ đầu, xoá view realtime/cảnh báo cũ
bash scripts/demo.sh stream-status
```

**Bước 4. Đưa dữ liệu thật vào Kafka** (D3 sẽ có số liệu sau khoảng 1 phút):

```bash
# CCU hiện tại của 100 game, gọi thẳng Steam (khoảng 3 phút)
CRAWLER_OUTPUT=kafka python -m crawlers.steam_ccu_crawler
# Review mới nhất trong 24 giờ qua; state riêng để không ảnh hưởng crawl vào data/raw (khoảng 5 phút)
CRAWLER_OUTPUT=kafka CURSOR_STATE_DIR=data/crawler_state/stream CRAWLER_REVIEW_DAYS=1 CRAWLER_REVIEW_BATCHES=2 \
  python -m crawlers.steam_reviews_crawler
```

**Bước 5. Bơm tình huống để demo cảnh báo** (D4, sau khoảng 1 phút):

```bash
python pipeline.py inject -- bombing --appid 730 --count 80          # S2 → REVIEW_BOMBING
python pipeline.py inject -- ccu-spike --appid 730 --factor 3        # S3 → CCU_SPIKE
```

Sự kiện bơm vào có `source=demo_injection`; B2 loại chúng nên batch và dashboard batch không bị ảnh hưởng. S3 so CCU với baseline **cùng khung giờ UTC**. Nếu lệnh `ccu-spike` báo chưa có baseline cho giờ hiện tại, thu một lượt CCU rồi tính lại baseline (khoảng 5 phút). Khi vòng lặp CCU (mục 4.3, A6) đã chạy ít nhất 24 giờ thì không cần bước này:

```bash
python -u -B -m crawlers.collect_local --sources ccu --max-requests 300
python pipeline.py --profile local b2 --raw data/raw --lake data/lake -- --only ccu
python pipeline.py --profile local b7 --raw data/raw --lake data/lake
```

**Bước 6 (tùy chọn). B1 và hợp nhất Lambda:**

```bash
python pipeline.py --profile local b1 --raw data/kafka_demo_raw --lake data/kafka_demo_lake -- --topic all
python pipeline.py merge
```

B1 chép Kafka xuống raw riêng (`data/kafka_demo_raw`). Không ghi vào `data/raw`, vì Kafka có thể chứa dữ liệu replay đã đổi timestamp. `merge` xoá các số liệu realtime mà batch đã bao phủ (trước 00:00 UTC của ngày mới nhất trong batch), giữ realtime của hôm nay.

**Kết thúc / trước buổi demo sau:**

```bash
bash scripts/demo.sh stream-stop
bash scripts/demo.sh stop dashboard; bash scripts/demo.sh stop streaming   # giữ volume
bash scripts/demo.sh reset-kafka     # trước demo: bỏ dữ liệu thử tải (SC3) / replay còn trong Kafka
```

**Kết quả lần chạy thử 12/11/2026:**

| Hạng mục | Kết quả |
| --- | --- |
| Batch B2→B8 + ghi ES | Xong; 19.861 dòng game/ngày, 34.725 review tìm kiếm, 100 game phân cụm |
| Trending (B6) | Dùng số review/ngày của Steam (histogram); ví dụ ROB RUN: 21.899 review/7 ngày so với 637 tuần trước |
| Kibana | 18/19 panel có dữ liệu. Panel "tác động giảm giá" trống đúng: cần ít nhất 2 snapshot giá liên tiếp quan sát được lúc bắt đầu sale |
| Streaming | 3.501 review thật + 100 CCU thật; không có cảnh báo giả. Hai tình huống bơm vào đều được phát hiện |
| Cảnh báo trên dữ liệu thật | Overwatch: 10 review tiêu cực/giờ so với mức thường 2,4 ± 1,6. Luật 3σ trên số đếm nhỏ thỉnh thoảng bắt những cụm như vậy; ngưỡng chỉnh qua `S2_SIGMA`, `S2_MIN_NEGATIVE` |
| Kiểm thử chạy thử 1 máy | FT6 PASS; SC1, SC3, SC4 chạy được (kết quả trong `tests/results/`). Số đo chính thức cần cụm (mục 5) |

**RAM:** Kafka 1 GB + ES/Kibana 2 GB + ba job streaming khoảng 1 GB mỗi job. Khi chạy batch, dừng streaming (`stream-stop`) nếu máy dưới 12 GB. `replay --retime` dồn review cũ vào thời điểm hiện tại, nên chỉ dùng cho thử tải (SC3); nó sẽ làm game nhỏ trông như bị bombing. Grafana D5 theo dõi hạ tầng cụm qua Prometheus, nên chỉ có trên Kubernetes.

---

## 5. Triển khai Kubernetes

Demo k3s thu gọn: [infra/k3s/README.md](infra/k3s/README.md). Kiểm thử chịu lỗi và benchmark nhiều máy: [infra/k3s/FAULT_TEST.md](infra/k3s/FAULT_TEST.md). Các cấu hình này nằm trong `k8s/demo/` và `k8s/fault-test/`, dùng riêng với bộ triển khai đầy đủ dưới đây.

### 5.1. Khi nào đưa dữ liệu lên HDFS?

Khi làm local theo mục 4, mỗi thành viên đọc raw trên máy mình. Khi chạy trên cụm, upload bộ raw **một lần** lên HDFS để Spark trên các node cùng truy cập; không cần mỗi thành viên upload một bản. Luồng xử lý là `raw trên HDFS → Spark → clean/curated trên HDFS + kết quả ES`. HDFS lưu dữ liệu; Spark thực hiện tính toán.

Với bộ demo `steam-demo`, trước tiên dựng cụm, triển khai dịch vụ, build/import image và chạy smoke theo [hướng dẫn k3s](infra/k3s/README.md). Sau đó, trên VM server đã cấu hình `kubectl`, giải nén dữ liệu từ Drive vào `data/raw` trong repo rồi chạy:

```bash
bash scripts/k3s-demo.sh upload-raw
bash scripts/k3s-demo.sh b2
kubectl -n steam-demo exec namenode-0 -- hdfs dfs -ls /steam/raw /steam/clean
```

Upload từ chối nếu thư mục nguồn tương ứng đã tồn tại trên HDFS để tránh nhập trùng. Lệnh `b2` tạo Job và đợi hoàn thành; nếu Job cũ còn tồn tại, script yêu cầu kiểm tra log trước khi chủ động xóa riêng Job đó để chạy lại.

**Bộ demo hiện cung cấp smoke và B2, chưa tự chạy toàn bộ B1–B8/S1–S3.** B2 demo chạy Spark local trong pod, chưa chứng minh driver/executor phân tán. Hướng dẫn benchmark Spark phân tán nằm trong `infra/k3s/FAULT_TEST.md`; bộ triển khai đầy đủ có phạm vi riêng ở mục 5.2. Các cấu hình cụm hiện mới được kiểm tra tĩnh, chưa có kết quả chạy trên cụm thật.

### 5.2. Bộ triển khai đầy đủ

Chỉ dùng các lệnh dưới sau khi đã chuẩn bị cụm và cấu hình theo [deployment guide](docs/deployment_guide.md); không dùng chúng để bật Compose local hoặc thay cho script `steam-demo`.

Cài operator và monitoring (chỉ làm 1 lần):

```bash
./scripts/setup_cluster.sh
```

Dựng hạ tầng, pipeline và dashboard:

```bash
REGISTRY='YOUR_REGISTRY' ./scripts/deploy_all.sh
```

Tạo secret chứa API key Steam:

```bash
kubectl create secret generic steam-api --from-literal=STEAM_API_KEY='YOUR_STEAM_API_KEY'
```

Chi tiết, cách nạp dữ liệu đã thu thập vào cụm, và cách truy cập Kibana/Grafana/Spark SQL: [docs/deployment_guide.md](docs/deployment_guide.md).

---

## 6. Kiểm thử

Kiểm thử offline observer/benchmark k3s: `python -m pytest tests/infrastructure`.

| Loại | Lệnh | Ghi chú |
| --- | --- | --- |
| Unit | `python -m pytest tests/unit` (hoặc chạy trong image) | Luật S2/S3, B4, crawler, vòng phản hồi |
| SC1/SC2 batch | `python tests/scalability/sc1_sc2_batch_benchmark.py --scales 100 500 1000 --executors 1 2 4 --runs 3` (`--profile k3s` trên cụm) | B2→B8 (+ B9 đo riêng, `--no-b9` để bỏ), tách `spark_startup`; raw `data/scale/raw_{scale}`; CSV thô + summary (trung vị, speedup) |
| SC3 streaming | `python tests/scalability/sc3_streaming_load_test.py --brokers <kafka> --label p6_e4` | Thông lượng, consumer lag, thời gian micro-batch |
| SC4 serving | `python tests/scalability/sc4_es_query_load.py --label es3 --wait-green` | p50/p95/p99 khi ES tăng từ 2 lên 3 node |
| FT1–FT5 | `./tests/fault_tolerance/chaos_test_scenarios.sh ft1` … `ft5 <node>` | **Xoá pod / drain node thật**; chỉ chạy trên cụm thử nghiệm |
| FT6 | `python tests/fault_tolerance/ft6_crawler_rate_limit.py` | Mock API trả 429; chạy local |

Số đo dùng cho báo cáo nằm ở `tests/results/common/` theo mẫu chung ([tests/results/README.md](tests/results/README.md)); CSV trong `tests/results/` được commit. Bằng chứng chạy trên cụm: [Phase 3](tests/results/phase3-local-20261124/README.md). Biểu đồ vẽ trong `notebooks/03_scalability_fault_tolerance_analysis.ipynb`.

---

## 7. Đã kiểm chứng và giới hạn

**Đã chạy thử** (Docker, dữ liệu mẫu):
- B1–B8 và hợp nhất view.
- S1–S3, với nguồn file và nguồn Kafka.
- Ghi đủ 15 index ES.
- Kibana D1–D4 render được; Grafana D5 import được.
- Hive Metastore 3.1.3 + PostgreSQL: bảng tự đăng ký, truy vấn Spark SQL được.
- Unit test, SC1–SC4 (bản rút gọn), FT6.
- Manifest K8s hợp lệ schema (kubeconform, kể cả CRD).

**Đã chạy trên cụm k3s thật** (4 VM Ubuntu trên Hyper-V, 23–29/11/2026): batch B2–B9 và streaming S1–S3 ở 100/500/1000 game × {1,2,4} executor × 3 lần; FT1–FT5 đạt, không mất dữ liệu. Xem [Phase 3](tests/results/phase3-local-20261124/README.md) và [k8s/phase3](k8s/phase3/README.md). SC4 (Elasticsearch) chỉ đo ở local. `deploy_all.sh` (bộ triển khai đầy đủ mục 5.2) chưa chạy trọn trên cụm.

**Giới hạn:**
- Chỉ phân tích văn bản review tiếng Anh; ngôn ngữ khác chỉ dùng nhãn `voted_up`.
- TF-IDF tính theo game (mỗi game là một văn bản).
- Panel HDFS trong Grafana D5 dựa trên trạng thái pod, không dùng JMX của NameNode.
