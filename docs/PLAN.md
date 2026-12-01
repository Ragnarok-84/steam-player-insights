# Kế hoạch hoàn thành repo Steam Player Insights

Cập nhật: 2026-12-01 (thứ Ba). **Hạn chót cả nhóm: Chủ nhật 06/12/2026, 21:00.** Bản trước (12/11) xem trong lịch sử git của file này.

## 1. Trạng thái (2026-12-01)

| Giai đoạn | Trạng thái | Bằng chứng |
| --- | --- | --- |
| 0 Thu thập | **Xong, đã đóng băng dữ liệu** (mục 2) | `data/target_apps.json` 1.000 game; `tests/results/common/crawl_*` |
| 1 Batch B2–B9 | Xong, chạy được ở local và trên k3s | `docs/reports/batch_benchmark_scale_20261120.md`; `tests/results/phase3-local-20261124/p3-batch-*` |
| 2 Speed S1–S3 + `merge_views` | Xong, có đo độ trễ end-to-end | `docs/reports/streaming_es_benchmark_scale_20261123.md`; `p3-s{1,2,3}-*` (81/81 lượt hợp lệ trên k3s) |
| 3 Phân tích bổ sung | Code xong (K-Means, review đáng ngờ, B9) | `decisions.md` mục 9 |
| 4 Dashboard D1–D4 | Xong; ảnh chụp ở 3 quy mô | `docs/screenshots/scale/` |
| 5 K8s | **Đã chạy trên cụm thật**: 4 VM Ubuntu trên Hyper-V, k3s `v1.34.12+k3s1` | `tests/results/phase2-local-20261123/`, `tests/results/phase3-local-20261124/environment/` |
| 6 Kiểm thử | SC1–SC3 đủ ma trận 100/500/1000 × {1,2,4} × 3 lần ở local và k3s; SC4 ở local; FT1–FT5 đạt, 0 mất dữ liệu; FT6 đạt | `tests/results/common/`, `tests/results/phase3-local-20261124/README.md` |
| 7 Bàn giao | **Chưa xong**: notebook chưa chạy, chưa trả lời 5 câu hỏi, chưa có báo cáo cuối, slide, video | Mục 3 |

Kết quả kiểm thử chịu lỗi trên k3s (`fault_100_k3s_20261129_D.csv`):

| Bài | Phục hồi (s) | Mất dữ liệu |
| --- | ---: | ---: |
| FT1 mất Kafka broker | 31 | 0 |
| FT2 mất HDFS DataNode | 51 | 0 |
| FT3a mất Spark executor | 5,0 | 0 |
| FT3b mất Spark driver (checkpoint) | 66,3 | 0 |
| FT4 mất ES data node | 63 | 0 |
| FT5 tắt nguồn worker | 323,6 | 0 |

## 2. Chốt dữ liệu (2026-12-01)

Nhóm thống nhất **không thu thêm dữ liệu**. Chi tiết và lý do: `decisions.md` mục 10.

- **Bộ phân tích** (`steam_1000g_20261126`): toàn bộ `data/raw` hiện có, 1.000 game, ngày thu 12/11–26/11 (11 ngày có dữ liệu, không liên tục). Gồm 1.484.774 bản ghi review raw (trước khử trùng), 171.673 snapshot CCU, 29.265 bản ghi metadata. Dùng cho notebook 01, 02 và 5 câu hỏi nghiệp vụ.
- **Bộ benchmark** (`steam_1000g_20261118`, tập con 100/500/1000 game): giữ nguyên, không đo lại. Dùng cho notebook 03 và phần SC/FT.
- **Bỏ:** vòng thu liên tục ≥ 14 ngày (T2), vòng phản hồi (T13), CronJob crawler trên cụm. Ghi thành hạn chế trong báo cáo.
- Không chạy lại crawler vào `data/raw`. Ai cần thử crawler thì dùng `--state-dir` và thư mục riêng.

## 3. Việc còn lại

| # | Việc | Người | Hạn | Xong khi |
| --- | --- | --- | --- | --- |
| V1 | Đóng gói bộ phân tích, tải lên Drive, ghi manifest (số bản ghi, độ phủ theo nguồn/nhóm game, khoảng ngày) | A | T4 02/12 | Cả nhóm tải được cùng một gói; `docs/reports/dataset_freeze_20261126.md` |
| V2 | Chạy B2–B9 trên bộ phân tích (`python pipeline.py batch --compact`), kiểm tra số dòng các bảng curated | B | T4 02/12 | `data/lake/curated` mới; số dòng ghi vào báo cáo dữ liệu |
| V3 | Notebook 01 (EDA) và 02 (cảm xúc, khía cạnh) chạy hết, lưu output trong `.ipynb` | B | T5 03/12 | Mọi cell có output, có hình |
| V4 | Notebook 03: biểu đồ SC1–SC4, FT1–FT5 từ `tests/results/common/` | D | T5 03/12 | Biểu đồ thời gian theo quy mô, speedup theo executor, bảng FT |
| V5 | Nạp ES từ bộ phân tích, chụp lại D1–D4 (bộ ảnh cho slide) | C | T5 03/12 | `docs/screenshots/final/d1..d4.png` |
| V6 | Trả lời 5 câu hỏi nghiệp vụ (mục 4) | B, C, lead | T6 04/12 | Mỗi câu có số liệu, khoảng thời gian, cỡ mẫu, hạn chế; gộp vào `docs/reports/business_questions.md` |
| V7 | Viết phần báo cáo cuối kỳ theo mục 5 | Mỗi người phần của mình | T6 04/12 | Bản nháp từng phần đã push |
| V8 | Ghép báo cáo cuối kỳ, sửa thống nhất số liệu | lead | T7 05/12 | Bản đầy đủ, mọi số liệu dẫn được về CSV/notebook |
| V9 | Slide | lead + mỗi người 2–4 slide phần mình | T7 05/12 | Bản đủ, đã chạy thử thuyết trình |
| V10 | Video demo hệ thống (README mục 4.11), dùng dự phòng khi demo trực tiếp lúc bảo vệ bị lỗi | C | T7 05/12 | Video 5–8 phút: crawl → Kafka → Spark → ES → Kibana, bơm sự kiện và thấy cảnh báo |
| V11 | ~~Video kiểm thử chịu lỗi~~ **Đã quay xong.** Còn: thêm link video vào `tests/results/phase3-local-20261124/README.md` | D | T4 02/12 | Link mở được trong nhóm |
| V12 | Người ngoài phần mình làm lại theo README từ đầu (bộ dữ liệu Drive → batch → dashboard) | A làm theo phần của C, C làm theo phần của B | T7 05/12 | Lỗi tài liệu đã sửa |
| V13 | Rà lần cuối, merge vào `main`, gắn tag `final` | lead | CN 06/12 | Repo, báo cáo, slide, video sẵn sàng nộp |

## 4. Năm câu hỏi nghiệp vụ

Dùng bộ phân tích. Mỗi câu ghi: con số chính, khoảng thời gian, số game và số review dùng, hạn chế.

| Câu hỏi | Người | Dữ liệu | Lưu ý khi kết luận |
| --- | --- | --- | --- |
| 1. Hài lòng thay đổi theo thời gian | B | `game_daily_stats`, `game_period_stats`, histogram | Review game lớn chỉ phủ gần đây; dùng histogram cho số đếm |
| 2. Khía cạnh bị phàn nàn | B | `aspect_stats`, `keywords`, B9 top từ âm | Chỉ review tiếng Anh; đọc mẫu review để kiểm tra từ điển |
| 3. Giờ chơi và đánh giá, "đáng tiền" | B | `playtime_buckets`, `game_retention` | "Chê sớm" là chỉ báo gián tiếp |
| 4. Bất thường (review bombing, CCU tăng/giảm đột ngột) | C | `review_baseline`, `ccu_baseline`, cảnh báo S2/S3 | Tách sự kiện bơm (`demo_injection`) và sự kiện thật; baseline CCU chỉ có 11 ngày |
| 5. Game tăng trưởng, tác động giảm giá | lead | `trending`, `event_impact`, `game_clusters` | **Chỉ 11 ngày CCU, không liên tục**: trending CCU là xu hướng ngắn hạn; giảm giá chỉ kết luận khi quan sát được bước chuyển trong 12/11–26/11. Xem lại cụm K-Means chỉ có 1 game |

## 5. Báo cáo cuối kỳ: dàn ý và người viết

| Chương | Nội dung | Người |
| --- | --- | --- |
| 1 | Bài toán, 5 câu hỏi, yêu cầu môn học | lead |
| 2 | Kiến trúc Lambda, công nghệ, cấu hình thu gọn so với thiết kế (`decisions.md` mục 2) | lead |
| 3 | Thu thập dữ liệu: nguồn Steam API, chọn game, crawl tăng dần, chi phí crawl theo quy mô, chốt dữ liệu | A |
| 4 | Batch layer B2–B9, xử lý file nhỏ, B9 so với VADER, SC1/SC2 | B |
| 5 | Speed layer S1–S3, `merge_views`, Elasticsearch, dashboard, SC3/SC4 | C |
| 6 | Triển khai k3s trên Hyper-V, FT1–FT6, tài nguyên | D |
| 7 | Kết quả 5 câu hỏi nghiệp vụ | B, C, lead (theo mục 4) |
| 8 | Hạn chế, hướng phát triển | lead (mỗi người gửi 2–3 ý) |

Quy ước: số liệu lấy từ CSV trong `tests/results/common/` hoặc output notebook, ghi nguồn. Báo cáo dùng trung vị của 3 lần đo. Không chép số từ báo cáo tiến độ 12/11.

## 6. Lịch theo ngày

| Ngày | Việc | Mốc kiểm tra cuối ngày |
| --- | --- | --- |
| T3 01/12 | Chốt dữ liệu, sửa tài liệu, phân công (file này) | Cả nhóm đọc và pull |
| T4 02/12 | V1, V2 | Gói dữ liệu trên Drive; lake mới |
| T5 03/12 | V3, V4, V5 | 3 notebook có output; ảnh D1–D4 |
| T6 04/12 | V6, V7 | Bản nháp 5 câu hỏi và từng chương |
| T7 05/12 | V8–V12; **họp nhóm tối, chạy thử thuyết trình** | Báo cáo, slide, video đủ bản |
| CN 06/12 | V13, sửa theo góp ý | 21:00 tag `final` |

Ai trễ mốc thì báo trong nhóm trước 21:00 ngày đó để chia lại việc.

## 7. Phân công

| Vai trò | Người | Việc |
| --- | --- | --- |
| A — Dữ liệu | Hai Long | V1, V12, chương 3 |
| B — Batch & phân tích | Mạnh Hùng | V2, V3, câu 1–3, chương 4 |
| C — Streaming, ES, dashboard | Mai Kiên | V5, V10, câu 4, chương 5 |
| D — Hạ tầng & kiểm thử | Nhật Trung | V4, V11, chương 6 |
| Trưởng nhóm | Nguyễn Quang Kiên | Câu 5, chương 1, 2, 7, 8; V8, V9, V13; review PR |

Mỗi người làm trên nhánh riêng, mở PR vào `main`; trưởng nhóm merge. Trước PR có CSV thì chạy `python tests/results_log.py check`.
