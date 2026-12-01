# Kế hoạch hoàn thành repo Steam Player Insights

Cập nhật: 2026-12-01 (thứ Ba, tối). **Hạn chót cả nhóm: Chủ nhật 06/12/2026, 21:00.** Bản trước (12/11) xem trong lịch sử git của file này.

## 1. Trạng thái (2026-12-01)

| Giai đoạn | Trạng thái | Bằng chứng |
| --- | --- | --- |
| 0 Thu thập | **Xong, đã đóng băng dữ liệu** (mục 2) | `data/target_apps.json` 1.000 game; `tests/results/common/crawl_*` |
| 1 Batch B2–B9 | Xong; chạy lại trên bộ phân tích ngày 01/12 (9 phút 45 giây, `local[4]`) | `docs/reports/batch_benchmark_scale_20261120.md`; `tests/results/phase3-local-20261124/p3-batch-*` |
| 2 Speed S1–S3 + `merge_views` | Xong, có đo độ trễ end-to-end | `docs/reports/streaming_es_benchmark_scale_20261123.md`; `p3-s{1,2,3}-*` (81/81 lượt hợp lệ trên k3s) |
| 3 Phân tích bổ sung | Xong. B8 K-Means đã sửa để cho cùng kết quả giữa các máy (silhouette 0,242); B9 so với VADER | `decisions.md` mục 9; `tests/results/summary/` |
| 4 Dashboard D1–D4 | Xong; ảnh chụp ở 3 quy mô | `docs/screenshots/scale/` |
| 5 K8s | **Đã chạy trên cụm thật**: 4 VM Ubuntu trên Hyper-V, k3s `v1.34.12+k3s1` | `tests/results/phase2-local-20261123/`, `tests/results/phase3-local-20261124/environment/` |
| 6 Kiểm thử | SC1–SC3 đủ ma trận 100/500/1000 × {1,2,4} × 3 lần ở local và k3s; SC4 ở local; FT1–FT5 đạt, 0 mất dữ liệu; FT6 đạt; unit 59/59 | `tests/results/common/`, `tests/results/phase3-local-20261124/README.md` |
| 7 Phân tích và bàn giao | **Notebook và 5 câu hỏi xong** (mục 4). **Còn: báo cáo cuối kỳ, slide, (video demo)** | `notebooks/01`–`04`; `tests/results/summary/` |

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

- **Bộ phân tích** (`steam_1000g_20261126`): toàn bộ `data/raw` hiện có, 1.000 game (60 `top_ccu`, 940 `stratified`), ngày thu 12/11–26/11 (11 ngày có dữ liệu, không liên tục). Raw: 1.484.774 bản ghi review, 171.673 snapshot CCU, 29.265 bản ghi metadata. Sau B2: 1.418.449 review (523.400 tiếng Anh). Dùng cho notebook 01, 02, 04.
- **Bộ benchmark** (`steam_1000g_20261118`, tập con 100/500/1000 game): giữ nguyên, không đo lại. Dùng cho notebook 03 và phần SC/FT.
- **Bỏ:** vòng thu liên tục ≥ 14 ngày (T2), vòng phản hồi (T13), CronJob crawler trên cụm. Ghi thành hạn chế trong báo cáo.
- Không chạy lại crawler vào `data/raw`. Ai cần thử crawler thì dùng `--state-dir` và thư mục riêng.

## 3. Việc

### 3.1. Đã xong ngày 01/12

| # | Việc | Kết quả |
| --- | --- | --- |
| V2 | Chạy B2–B9 trên bộ phân tích | `data/lake` mới, số dòng khớp lần chạy 28/11 (trừ `event_impact` 138 thay vì 137); bản cũ ở `data/_backup/lake_20261128`; log `data/logs/final_batch_20261201.log` |
| V3 | Notebook 01, 02 chạy hết, lưu output | Không cell lỗi |
| V4 | Notebook 03 viết lại, đọc `tests/results/common/` | Biểu đồ SC1–SC4, B9, FT; bảng ở `tests/results/summary/` |
| V6 | Trả lời 5 câu hỏi nghiệp vụ | `notebooks/04_business_questions.ipynb`; số liệu chính ở `tests/results/summary/business_key_numbers.json` |
| — | Sửa code | B8 gom về 1 partition, sắp theo `appid` trước K-Means và in silhouette; CronJob batch thêm `timeZone: Etc/UTC`; ConfigMap thêm `S2_MIN_NEGATIVE` |
| V11 | Video kiểm thử chịu lỗi | Trung đã quay |

### 3.2. Còn lại

| # | Việc | Người | Hạn | Xong khi |
| --- | --- | --- | --- | --- |
| V0 | Commit, mở PR các thay đổi ngày 01/12 vào `main` | lead | T4 02/12 | Cả nhóm pull được notebook và `tests/results/summary/` |
| V1 | Đóng gói bộ phân tích, tải lên Drive | A | T4 02/12 | Cả nhóm tải được cùng một gói |
| V7 | Viết phần báo cáo cuối kỳ theo mục 5 | Mỗi người phần của mình | T6 04/12 | Bản nháp từng phần đã push |
| V8 | Ghép báo cáo cuối kỳ, sửa thống nhất số liệu | lead | T7 05/12 | Bản đầy đủ, mọi số liệu dẫn được về CSV/notebook |
| V9 | Slide | lead + mỗi người 2–4 slide phần mình | T7 05/12 | Bản đủ, đã chạy thử thuyết trình |
| V10 | Video demo hệ thống (README mục 4.11), chỉ làm nếu đề yêu cầu hoặc cần dự phòng khi demo trực tiếp | C | T7 05/12 | Video 5–8 phút |
| V11b | Thêm link video FT vào `tests/results/phase3-local-20261124/README.md` | D | T4 02/12 | Link mở được trong nhóm |
| V13 | Rà lần cuối, merge vào `main`, gắn tag `final` | lead | CN 06/12 | Repo, báo cáo, slide sẵn sàng nộp |

Bỏ V5 (chụp lại D1–D4): dùng bộ ảnh 3 quy mô có sẵn ở `docs/screenshots/scale/`. Bỏ V12 (người ngoài chạy lại) nếu thiếu thời gian.

## 4. Năm câu hỏi nghiệp vụ: kết quả

Nguồn: `notebooks/04_business_questions.ipynb`, bộ phân tích. Mỗi câu khi viết báo cáo phải ghi kèm khoảng thời gian, cỡ mẫu và hạn chế (đã có trong notebook).

| Câu hỏi | Kết quả chính | Hạn chế phải ghi |
| --- | --- | --- |
| 1. Hài lòng thay đổi theo thời gian | Tỷ lệ tích cực theo tháng (12 tháng gần nhất) 81–84%. 307 game có ≥ 50 review trong 30 ngày (27/10–26/11): trung vị lệch −0,3 điểm so với tỷ lệ trọn đời; 24 game giảm ≥ 10 điểm, 21 game tăng ≥ 10 điểm. `top_ccu` 78,7% so với `stratified` 83,4% | Game lớn chỉ crawl được review gần đây |
| 2. Khía cạnh bị phàn nàn | Nhiều lần nhắc trong review chê nhất: gameplay, story, bug. Tỷ lệ chê cao nhất: cheating 73%, bug 48%, server 45%. Từ âm mạnh nhất của B9: boring, unplayable, abandoned, refund | Chỉ 523.400 review tiếng Anh; từ điển dựa trên từ khoá |
| 3. Giờ chơi và đánh giá | % tích cực theo giờ chơi lúc review: <2h 64%, 2–10h 82%, 10–50h 86%, 50–200h 86%, >200h 79%. Tương quan giờ chơi và % tích cực theo game yếu (Spearman 0,11, 882 game). 96 game có > 20% review là chê khi chơi < 2h | "Chê sớm" là chỉ báo gián tiếp |
| 4. Bất thường | Luật S2 áp lên 12/11–26/11: 453 giờ cảnh báo ở 27 game (ROB RUN, Call of Duty, HELLDIVERS 2, AION 2…). Luật S3: 1.301 snapshot cảnh báo ở 138/278 game; đã loại 106 snapshot bằng 0 (lượt thu lỗi). 32,4% review bị B2 gắn cờ đáng ngờ, chủ yếu do tài khoản 1 review hoặc nội dung trùng | Baseline CCU chỉ khoảng 7 mẫu/khung giờ nên nhiều cảnh báo; cờ đáng ngờ quá rộng, không kết luận là spam |
| 5. Tăng trưởng, giảm giá | Top trending ngày 25/11: MECCHA CHAMELEON, Valheim, Subnautica 2, shapez 2, The Escapists 2 (13/15 dựa trên histogram). 138 đợt bắt đầu giảm giá, trung vị giảm 70%: số review 7 ngày sau gấp 1,28 lần 7 ngày trước (58% đợt tăng), % tích cực gần như không đổi (+0,6 điểm); mức giảm không tương quan với mức tăng review | 11 ngày CCU không liên tục; trùng mùa sale, không có nhóm đối chứng |
| Phụ: cụm B8 | 6 cụm, 36–354 game mỗi cụm, silhouette 0,242. Ví dụ: cụm 120 game tích cực 60%, chê sớm 29%, giờ chơi trung vị 2,7h; cụm 36 game giờ chơi trung vị 193h | Silhouette thấp: cụm chồng lấn, chỉ dùng mô tả |

## 5. Báo cáo cuối kỳ: dàn ý và người viết

| Chương | Nội dung | Người | Nguồn số liệu |
| --- | --- | --- | --- |
| 1 | Bài toán, 5 câu hỏi, yêu cầu môn học | lead | `docs/BigData.md` mục 1 |
| 2 | Kiến trúc Lambda, công nghệ, cấu hình thu gọn so với thiết kế | lead | `decisions.md` mục 2 |
| 3 | Thu thập dữ liệu: nguồn Steam API, chọn game, crawl tăng dần, chi phí crawl theo quy mô, chốt dữ liệu | A | `summary/crawl_cost.csv`, `storage.csv`; notebook 01 |
| 4 | Batch layer B2–B9, xử lý file nhỏ, B9 so với VADER, SC1/SC2 | B | `summary/batch_*.csv`, `ml_*.csv`; notebook 03 |
| 5 | Speed layer S1–S3, `merge_views`, Elasticsearch, dashboard, SC3/SC4 | C | `summary/streaming*.csv`, `es_query.csv`; ảnh `docs/screenshots/scale/` |
| 6 | Triển khai k3s trên Hyper-V, FT1–FT6, tài nguyên | D | `summary/fault_tolerance.csv`, `resource.csv`; Phase 3 README |
| 7 | Kết quả 5 câu hỏi nghiệp vụ | lead (dùng mục 4) | notebook 04, `summary/business_*` |
| 8 | Hạn chế, hướng phát triển | lead (mỗi người gửi 2–3 ý) | Cột "Hạn chế" mục 4; `decisions.md` mục 10 |

Quy ước: số liệu lấy từ `tests/results/summary/`, `tests/results/common/` hoặc output notebook, ghi nguồn. Báo cáo dùng trung vị của 3 lần đo. Không chép số từ báo cáo tiến độ 12/11.

## 6. Lịch theo ngày

| Ngày | Việc | Mốc kiểm tra cuối ngày |
| --- | --- | --- |
| T3 01/12 | Chốt dữ liệu; sửa code; chạy batch, 4 notebook, 5 câu hỏi | Xong |
| T4 02/12 | V0, V1, V11b; bắt đầu V7 | PR đã merge; gói dữ liệu trên Drive |
| T5 03/12 | V7 | Bản nháp chương 3–6 |
| T6 04/12 | V7 (chương 1, 2, 7, 8) | Đủ bản nháp mọi chương |
| T7 05/12 | V8, V9, (V10); **họp nhóm tối, chạy thử thuyết trình** | Báo cáo, slide đủ bản |
| CN 06/12 | V13, sửa theo góp ý | 21:00 tag `final` |

Ai trễ mốc thì báo trong nhóm trước 21:00 ngày đó để chia lại việc.

## 7. Phân công

| Vai trò | Người | Việc |
| --- | --- | --- |
| A — Dữ liệu | Hai Long | V1, chương 3 |
| B — Batch & phân tích | Mạnh Hùng | Chương 4 |
| C — Streaming, ES, dashboard | Mai Kiên | Chương 5, (V10) |
| D — Hạ tầng & kiểm thử | Nhật Trung | V11b, chương 6 |
| Trưởng nhóm | Nguyễn Quang Kiên | V0, chương 1, 2, 7, 8; V8, V9, V13; review PR |

Mỗi người làm trên nhánh riêng, mở PR vào `main`; trưởng nhóm merge. Trước PR có CSV thì chạy `python tests/results_log.py check`.
