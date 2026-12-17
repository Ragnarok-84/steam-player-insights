# Thiết Kế Dashboard - Steam Player Insights

Hệ thống cung cấp 5 bộ dashboard chính theo yêu cầu đề bài.

**Cài đặt:**
- Kibana D1–D4: chạy `python pipeline.py kibana-setup` (cần `KIBANA_HOST`; trên cụm, `deploy_all.sh` đã tự chạy).
  - Panel là Vega, định nghĩa trong `dashboards/setup_kibana.py`.
  - Bản export nằm ở `dashboards/kibana/steam_dashboards.ndjson`; có thể import tay qua Stack Management → Saved Objects.
- Grafana D5: `dashboards/grafana/d5_system.json`.
  - Trên cụm được nạp qua ConfigMap có label `grafana_dashboard`.
  - Ở nơi khác, import tay qua Dashboards → Import.

**Khác biệt so với thiết kế:**
- D2 hiện từ khoá TF-IDF bằng word cloud (Vega).
- Mốc cập nhật/giảm giá xem ở panel "tác động giảm giá" của D4.
- D2 lọc theo game bằng ô tìm kiếm: `appid:<id>`.
- D2 hiển thị điểm tại mỗi ngày có mẫu CCU; ngày không thu thập được giữ là
  thiếu dữ liệu, không suy ra CCU bằng 0. CCU trung bình và đỉnh được tính từ
  các snapshot đã thu trong ngày.
- D3 cộng các cửa sổ review 5 phút theo từng khoảng 5 phút, theo thời gian tạo
  review. Khoảng không có bản ghi không được vẽ; chúng có thể là thời gian không
  có dữ liệu streaming, không nhất thiết là không có review. Tải SC3 có đặt lại
  thời gian sự kiện và không thể xem là lưu lượng review thực tế.
- Tỷ lệ tích cực D3 chia tổng review tích cực cho tổng review trong mỗi cửa sổ
  60 phút, cập nhật theo bước 5 phút. Panel CCU lấy giá trị trung bình của cửa
  sổ 10 phút cao nhất trong khoảng chọn, không phải snapshot mới nhất.

### Chạy lại và chụp ảnh

`data/raw/` và `data/lake/` không được đưa lên Git. Để tái hiện cùng kết quả,
người chạy cần nhận đúng bộ raw từ nhóm và giải nén ở gốc repo như README mục
4.3; chỉ clone/pull code là chưa đủ. Dùng một bộ raw và một index Elasticsearch
mới cho mỗi lần tái hiện để tránh tài liệu cũ còn sót sau khi upsert. Lệnh batch
ghi đè kết quả lake và bước merge dọn các cửa sổ realtime đã được batch bao phủ.

Trên Linux/WSL đã có Docker, Python 3.11, Java 17 và môi trường theo README:

```bash
conda activate steam-insights
bash scripts/demo.sh up dashboard
export SPARK_MASTER='local[2]' SPARK_DRIVER_MEMORY=2g SPARK_SHUFFLE_PARTITIONS=4
export PYSPARK_PYTHON="$(command -v python)" PYSPARK_DRIVER_PYTHON="$(command -v python)"
export HIVE_METASTORE_URI_LOCAL='' ELASTICSEARCH_HOSTS='http://localhost:9200'
export ELASTICSEARCH_USER='' ELASTICSEARCH_PASSWORD='' KIBANA_HOST='http://localhost:5601'
bash scripts/demo.sh init-es
python pipeline.py kibana-setup
python pipeline.py --profile local batch --raw data/raw --lake data/lake --es
```

Nếu chỉ cần D1–D4, có thể thêm `--skip b8 b9` để bỏ phân cụm và huấn luyện mô
hình, giảm thời gian và bộ nhớ; đây không phải lần chạy toàn bộ batch.

Mở `http://localhost:5601/app/dashboards`. Với snapshot phân tích 12–26/11/2026,
chọn khoảng tuyệt đối bao phủ giai đoạn đó; D2 lọc `appid:730`. Các panel thể
loại và khía cạnh lưu theo tháng tại ngày đầu tháng, nên khi xem tháng 11 phải
chọn khoảng bắt đầu từ 01/11 để có những panel này. Panel giờ chơi, từ khóa và
heatmap giá dùng bảng tổng hợp không có thời gian và không thay đổi theo bộ lọc
ngày. CCU phụ thuộc các ngày thực sự có snapshot; ngày không có dữ liệu không
có nghĩa là số người chơi bằng 0.

D3 cần Kafka và job streaming riêng; chỉ chạy batch sẽ không có dữ liệu D3.
Xem README mục 4.11 để chạy streaming. Nếu dùng `replay --retime` để demo, ghi rõ
trong chú thích ảnh rằng đó là dữ liệu phát lại, không phải lưu lượng hiện tại.

### Cập nhật giao diện D1 cho demo

D1 có banner, bốn thẻ chỉ số (review, tỷ lệ tích cực, số game, CCU đỉnh),
biểu đồ xu hướng màu xanh, thanh thể loại màu teal và tooltip chi tiết.
Các chỉ số nhận bộ lọc và khoảng thời gian của dashboard; số game dùng cardinality
ước lượng của Elasticsearch. Biểu đồ giá bán dùng bảng tổng hợp toàn bộ kỳ dữ liệu.

Trong môi trường Python của dự án, cập nhật riêng D1 trên Kibana local:

```bash
KIBANA_HOST=http://localhost:5601 ELASTICSEARCH_USER='' ELASTICSEARCH_PASSWORD='' \
  python pipeline.py kibana-setup -- --overview-only
```

Lệnh này chỉ ghi đè giao diện D1, không chạy Spark và không nạp lại dữ liệu.
Tải lại trang `http://localhost:5601/app/dashboards#/view/steam-d1-overview` sau khi import.
Bản xuất `dashboards/kibana/steam_overview.ndjson` cũng có thể được import bằng
Stack Management → Saved Objects → Import (cho phép ghi đè).

---

## 1. D1: Tổng quan thị trường (Kibana)
* **Mục đích:** Cung cấp bức tranh tổng quát về xu hướng và phản ứng của người chơi trên toàn bộ các tựa game được theo dõi.
* **Các biểu đồ chính:**
  * **Line chart:** Số lượng review theo thời gian (ngày/tuần).
  * **Bar chart:** Tỷ lệ % đánh giá tích cực theo thể loại game (Action, RPG, Strategy, Indie...).
  * **Horizontal Bar / Leaderboard:** Top game có lượng người chơi đồng thời (CCU) cao nhất.
  * **Pie / Donut chart:** Phân bố review theo ngôn ngữ (English, Schinese, Russian, Vietnamese...).
  * **Heatmap:** Phân tích tương quan giữa Khoảng giá bán (Price) và Tỷ lệ hài lòng (% positive).

---

## 2. D2: Chi tiết game (Kibana)
* **Mục đích:** Dành cho nhà phát triển / nhà phát hành muốn theo dõi chuyên sâu một tựa game cụ thể.
* **Các biểu đồ chính:**
  * **Timeline chart:** Tỷ lệ đánh giá tích cực theo tuần, có đánh dấu (annotation) các mốc cập nhật (patch notes) và đợt giảm giá (sales).
  * **Time series:** Biểu đồ dao động CCU theo từng khung giờ trong ngày và theo tuần.
  * **Stacked bar chart:** Tỷ lệ hài lòng theo từng nhóm giờ chơi (<2h, 2–10h, 10–50h, 50–200h, >200h).
  * **Radar / Bar chart:** Tỷ lệ phàn nàn phân theo khía cạnh (performance, bug, price, server, gameplay, story, cheating).
  * **Tag Cloud (Word Cloud):** Các từ khóa nổi bật được trích xuất bằng TF-IDF trong các bài review tiêu cực.

---

## 3. D3: Giám sát thời gian thực (Kibana / Realtime View)
* **Mục đích:** Theo dõi diễn biến tức thời từ luồng streaming.
* **Các biểu đồ chính:**
  * **Metric counter:** Số bài review mới được đăng tải trong mỗi giờ gần nhất.
  * **Gauge / Line chart:** Tỷ lệ hài lòng trung bình trong cửa sổ 60 phút gần nhất.
  * **Realtime Table:** Danh sách top game có CCU hiện tại cao nhất (cập nhật mỗi 5 phút).

---

## 4. D4: Cảnh báo & Xu hướng (Kibana)
* **Mục đích:** Cảnh báo sớm các sự kiện bất thường và phát hiện game tiềm năng.
* **Các biểu đồ chính:**
  * **Alert Table:** Danh sách các sự kiện nghi vấn *Review Bombing* (số review tiêu cực vượt ngưỡng trung bình + 3σ).
  * **Anomaly Table:** Cảnh báo đột biến tăng / sụt giảm mạnh số người chơi CCU (>50% so với ngày trước).
  * **Trending Board:** Bảng xếp hạng các game đang có tốc độ tăng trưởng CCU và review cao nhất tuần.

---

## 5. D5: Giám sát hệ thống (Grafana)
* **Mục đích:** Giám sát tài nguyên hạ tầng, phục vụ kiểm thử Scalability và Fault-Tolerance.
* **Các chỉ số chính:**
  * **Kafka Consumer Lag:** Độ trễ tiêu thụ message của các consumer group (`batch-ingest`, `spark-streaming`).
  * **Kafka Throughput:** Số lượng message/giây và MB/giây nhận vào cluster.
  * **HDFS Health:** Dung lượng sử dụng, số DataNodes khả dụng (Live/Dead), số block missing/under-replicated.
  * **Kubernetes Resources:** Tỷ lệ sử dụng CPU & RAM của từng Pod (Kafka brokers, Spark executors, Elasticsearch nodes).
