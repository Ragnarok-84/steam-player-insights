# Steam Player Insights · Bốn tầng kiến trúc Lambda

Các sơ đồ đọc từ trái sang phải, theo bố cục của [BigData.png](BigData.png). Mỗi khối ghi dạng dữ liệu và cách phân vùng tại bước lưu tương ứng.

## 1. Ingestion · Từ Steam API đến Kafka

```mermaid
flowchart LR
    A["NGUỒN<br/>Steam API<br/>Phản hồi JSON qua HTTP"] -->|GET| B["CRAWL / PRODUCE<br/>Python crawler · K8s CronJob<br/>Bản ghi trong bộ nhớ → JSON UTF-8"]
    subgraph K["KAFKA · KRaft, 3 broker"]
        R["steam.reviews.raw<br/>Nội dung review, voted_up, thời điểm<br/>6 partition"]
        C["steam.players.ccu<br/>appid, timestamp, player_count<br/>3 partition"]
        M["steam.games.meta<br/>Thông tin game, giá, tag, histogram<br/>3 partition"]
    end
    B -->|Produce| R
    B --> C & M
    R & C & M --> D["BATCH · B1<br/>Đọc tăng dần theo offset"]
    R & C --> E["SPEED · S1–S3<br/>Đọc review và CCU liên tục"]
```

Kafka lưu bản ghi JSON trong các topic trên, mỗi partition có 3 bản sao tính cả bản chính (RF = 3). Key là `appid` cho review và CCU, còn metadata dùng `appid`, `appid:store` hoặc `appid:histogram`. Crawler chia game cho worker theo `appid % N`. [Producer](../crawlers/common/kafka_producer.py) · [Kafka topics](../k8s/kafka/kafka-topics.yaml) · [Chia worker](../crawlers/common/targets.py)

## 2. Batch · Từ Kafka đến Parquet

```mermaid
flowchart LR
    A["NGUỒN<br/>Kafka · review, CCU, metadata<br/>Bản ghi JSON"] -->|B1 đọc theo offset| R["HDFS /steam/raw<br/>JSON Lines gzip · partition theo ngày dt"]
    subgraph C["B2 · HDFS /steam/clean · Parquet"]
        CR["Review đã làm sạch<br/>Partition theo tháng ym"]
        CC["Lịch sử CCU<br/>Partition theo ngày dt"]
        CM["Metadata game và review theo ngày<br/>Parquet theo từng bảng"]
    end
    subgraph D["B3–B9 · HDFS /steam/curated · Parquet"]
        DR["Cảm xúc từng review · B5<br/>Partition theo tháng ym"]
        DA["Thống kê, trending và kết quả phân tích<br/>Parquet theo từng bảng"]
        DB["Baseline review và CCU · B7<br/>Hai bảng Parquet"]
    end
    R -->|B2 làm sạch| C
    C -->|Chạy các job phân tích| D
    D --> E["SERVING<br/>Spark SQL đọc Parquet<br/>Các job batch ghi index ES"]
    DB -.-> F["SPEED<br/>S2 và S3 đọc baseline"]
```

`dt` là thư mục theo ngày và `ym` theo tháng. Với B1, ngày lấy từ timestamp của bản ghi Kafka. Trong curated, bảng `review_sentiment` của B5 chia theo `ym`. [B1](../processing/batch/b1_ingest_raw.py) · [B2](../processing/batch/b2_clean_raw.py) · [B5](../processing/batch/b5_aspect_sentiment.py) · [Pipeline batch](../pipeline.py)

## 3. Speed · Từ sự kiện đến chỉ số và cảnh báo

```mermaid
flowchart LR
    R["Kafka · steam.reviews.raw<br/>JSON · 6 partition"]
    C["Kafka · steam.players.ccu<br/>JSON · 3 partition"]
    B["Batch B7 · 2 bảng Parquet<br/>review_baseline và ccu_baseline"]
    subgraph S["SPARK STRUCTURED STREAMING · checkpoint trên HDFS"]
        S1["S1 · Số review, tỷ lệ tích cực<br/>Cửa sổ 5 và 60 phút"]
        S2["S2 · Cảnh báo review bombing<br/>Cửa sổ 60 phút, trượt 10 phút"]
        S3["S3 · Chỉ số và cảnh báo CCU<br/>Cửa sổ 10 phút"]
    end
    subgraph E["ELASTICSEARCH · document JSON"]
        M["realtime_game_metrics<br/>Chỉ số review và CCU · 1 primary shard"]
        A["alerts<br/>Cảnh báo review và CCU · 1 primary shard"]
    end
    R --> S1 & S2
    C --> S3
    B -.-> S2 & S3
    S1 & S3 --> M
    S2 & S3 --> A
    S2 & S3 --> K["Kafka · steam.alerts<br/>Cảnh báo JSON · 1 partition"]
```

Mỗi truy vấn streaming có checkpoint riêng. Các cửa sổ thời gian là nhóm dùng để tính chỉ số theo game. [S1–S3](../processing/streaming) · [Kafka topics](../k8s/kafka/kafka-topics.yaml) · [Cấu hình index](../storage/elasticsearch/indices_mapping.json)

## 4. Serving · Từ dữ liệu đã xử lý đến truy vấn

```mermaid
flowchart LR
    B["BATCH<br/>Parquet trong /steam/curated"]
    S["SPEED<br/>Chỉ số theo cửa sổ và cảnh báo"]
    subgraph E["ELASTICSEARCH · document JSON"]
        EB["batch_* · Thống kê và phân tích<br/>1 primary shard mỗi index"]
        ER["reviews_search · Nội dung review<br/>3 primary shard"]
        EM["realtime_game_metrics · Chỉ số realtime<br/>1 primary shard"]
        EA["alerts · Cảnh báo<br/>1 primary shard"]
    end
    subgraph K["TIÊU THỤ · KIBANA"]
        K1["D1 · Tổng quan<br/>D2 · Chi tiết game"]
        K3["D3 · Realtime"]
        K4["D4 · Cảnh báo và xu hướng"]
    end
    B --> Q["SPARK SQL<br/>Truy vấn trực tiếp trên Parquet"]
    B --> EB & ER
    S --> EM & EA
    EB -->|Lấy ngày batch mới nhất| M["merge_views<br/>Tính cutoff"]
    M -.->|Dọn cửa sổ đã được batch bao phủ| EM
    EB & ER --> K1
    EM --> K3
    EB & EA --> K4
```

Elasticsearch cấu hình 1 replica cho mỗi primary shard. `merge_views` lưu cutoff vào index `serving_state`. [Cấu hình index](../storage/elasticsearch/indices_mapping.json) · [merge_views.py](../processing/serving/merge_views.py) · [Dashboard Kibana](../dashboards/setup_kibana.py)
