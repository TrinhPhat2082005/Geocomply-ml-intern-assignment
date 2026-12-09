# Session risk scoring

Nhận từng session, tạo 67 feature và chấm điểm bằng Random Forest đã train. Có sẵn model và dữ liệu mẫu; không cần train lại.

## Cấu trúc repository

```text
data/                            CSV gốc và các lần chia train/val/test
preprocess/feature_engineering.ipynb
utils/filter.py                  Logic trích xuất 67 feature dùng chung
training/
  training.ipynb                 Đánh giá model và refit bản triển khai
  data_exploration.ipynb         Khảo sát account, dữ liệu và thời gian RF
  checkpoint_4_pipeline/         RF + preprocessing + defaults + threshold
  artifacts/                    Model/score/metric của 5 lần chia account
pipeline/
  config.json                   Chọn model, kiểm hash và ngưỡng
  src/                          Source, queue, worker RF, output và checkpoint
  test/                         Clock ảo và regression/fault tests
tests/test_filter.py             Kiểm tra feature extractor
evaluation/                     Output và báo cáo được tạo khi chạy
requirements.txt                Một bộ dependency đã pin cho toàn dự án
Makefile                        Các lệnh cài đặt, test và clock ảo
PLAN.md                         Thiết kế và quyết định xử lý dữ liệu
```

## How to run

Cần Git, **Python 3.12**, internet để cài dependency; GNU Make là tùy chọn. Đã kiểm chứng Python **3.12.16** trên Windows với virtualenv mới, cài requirements, `pip check`, tests và bản export thư mục riêng. Chạy mọi lệnh từ thư mục gốc repository.

```sh
git clone https://github.com/TrinhPhat2082005/Geocomply-ml-intern-assignment.git
cd Geocomply-ml-intern-assignment
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip check
python -m pipeline.test.run_tests
python -m pipeline.test.evaluate --mode clock
```

Windows PowerShell: tạo môi trường bằng `py -3.12 -m venv .venv`, rồi dùng `.\.venv\Scripts\python.exe` thay `python`; không bắt buộc activate môi trường. Ví dụ `.\.venv\Scripts\python.exe -m pipeline.test.run_tests`.

Nếu dùng Make: sau khi activate, chạy `make install`, `make test`, `make clock`. `make reproduce` kiểm tra bản export tối thiểu ở thư mục mới, dùng interpreter/dependency hiện có. Notebook chỉ phục vụ khảo sát/training; không cần mở notebook để inference.

## Kiến trúc pipeline

```text
CSV/JSONL producer → queue giới hạn → một worker: transform → RF → threshold
       └─ queue đầy → errors.jsonl           └─ scores.jsonl / errors.jsonl
                                                       + checkpoint
```

RF nạp một lần; worker chấm ngay từng flow, không gom batch. Queue mặc định 1.024 flow. Stream quan sát có gap trung bình khoảng 19,5 phút, nhỏ nhất 59,573 ms; khảo sát RF riêng trung bình 51,88 ms/flow. Các số này giải thích lựa chọn kiến trúc, không bảo đảm queue không bao giờ tràn.

- Flow không vào được queue lưu raw với `type_error=queue_full`, cảnh báo stderr; queue cũ vẫn chạy, flow sau vẫn được nhận khi có chỗ.
- Parse/transform/predict lỗi từng flow lưu `Can_not_detect` và tiếp tục. Không giả score bằng 0.
- Model không load/hash sai thì fail trước khi nhận dữ liệu; lỗi nguồn/đĩa/checkpoint báo lỗi vận hành và thoát khác 0, không xác nhận đã lưu.
- JSONL flush/fsync trước checkpoint; checkpoint giữ prefix hoàn tất và các khoảng hoàn tất sau flow chưa xong. Resume rollback phần chưa commit, tránh thiếu/trùng. Một bộ output chỉ có một process ghi.

Muốn chạy nguồn đầy đủ theo timestamp thật: `python -m pipeline.src` hoặc `make serve`; file trải gần **60 ngày**, lệnh này cố ý chờ theo timestamp. Resume bằng cùng input/config/output và `--resume`. Dùng `--arrival-mode burst` hoặc `--speed` chỉ khi chủ ý thử tải/tăng tốc.

`PIPELINE_CONFIG` và `PIPELINE_OUTPUT_DIR` thay mặc định runtime; flag CLI ưu tiên hơn biến môi trường. Model factory nhận đủ 67 feature và trả score [0,1], cho phép thay kiến trúc mà giữ source/worker/sink.

## Clock ảo và output

Clock ảo chấm toàn bộ 4.430 flow bằng **RF thật** và đo service thực tế để xác định lúc worker rảnh. Giữ gap trên timeline logic, chỉ nhảy qua thời gian nhàn rỗi; flow đến khi worker bận vẫn phải qua queue. Không đẩy cả CSV thành burst. Đây là mô phỏng lịch một worker, chưa tái hiện đầy đủ scheduling OS/tranh chấp producer-sink.

Timestamp thiếu phát tại mốc trước, giữ nguyên raw; timestamp đi lùi được clamp lịch và đếm riêng. `service_ms` gồm tạo feature, inference và ghi output/checkpoint; diagnostic CSV có trong wall time tổng nhưng không trong service. `end_to_end_ms` còn gồm chờ queue. Tổng thời gian lệnh không gồm import Python trước entry point.

| File được tạo | Ý nghĩa |
| --- | --- |
| `evaluation/RESULTS.md` | Trang tổng hợp kết quả sau khi chạy. |
| `evaluation/test_report.json` | Kết quả và tên từng regression/fault test. |
| `evaluation/output_clock_ao/REPORT.md` | Bảng thời gian và audit toàn stream. |
| `*/scores.jsonl`, `*/errors.jsonl` | Score từng session hoặc raw flow lỗi và nguyên nhân. |
| `*/timings.csv` | Lịch đến, queue wait, transform, inference, sink và end-to-end từng flow. |
| `*/summary.json`, `*/audit.json` | Tổng thời gian, phân vị latency, số lượng, coverage, kiểm tra ID/score/threshold/thiếu/trùng. |
| `*/checkpoint.json` | Tiến độ đã lưu bền vững. |

Output runtime được tạo tại máy chạy, không lưu sẵn trong Git. Ví dụ định dạng thành công:

```json
{"status":"ok","session_id":"example","risk_score":0.73,"prediction":1,"data_missing":["battery_level"],"threshold":0.6216410227796889,"model_version":"rf-simple-300-full-4aba1d3590a7","source_sequence":1}
```

Output thật còn có dòng/offset nguồn. `prediction=1` khi score ≥ threshold. `data_missing` liệt kê feature phải fallback, không đưa thêm feature vào RF. Lỗi có score/prediction null và giữ raw flow; sensor vắng bình thường không bị đánh lỗi missing. Stream không có nhãn: tỷ lệ cảnh báo **không phải FPR**, không tính ACC/F1/recall từ stream.

Lượt clock ảo đã kiểm tra: **4.430 score, 0 lỗi, không thiếu/trùng**, 219 cảnh báo, queue peak 1/1.024; tổng 361,96 s, service mean 81,19 ms/flow, end-to-end P95 138,58 ms. Đây là phép đo Windows máy phát triển, không phải SLA hoặc benchmark tải 100 lần. Dùng output mới khi muốn giữ lịch sử: `--output-root evaluation/run_02`.

## Model và đánh giá

`event_ts` → ngày trong tuần/quý; 8 sensor → 8 cờ và 24 thống kê; permission → 10 cờ và tổng mã học từ train; UA → major/minor/patch. Giữ 15 cột số, mã hóa 3 cột danh mục và cờ `missing_sensor_consist`. Bỏ ID/timestamp thô. Median/mean, schema và mã permission lưu cùng model; không fit lại từ stream. Xem [PLAN.md](PLAN.md).

RF simple: 300 cây, depth 8, min leaf 5, class weight balanced. Đánh giá bằng **5 lần chia account gần 8:1:1**, tách account giữa train/val/test mỗi vòng; đây là repeated group splitting. Chọn ngưỡng quantile 0,995 benign train để cân nhắc FPR ổn định và recall attack.

| Metric account-split, mean ± std | Giá trị |
| --- | ---: |
| ACC | 98,00% ± 1,27 điểm % |
| F1 | 0,8407 ± 0,0957 |
| FPR thực tế | 1,09% ± 1,27 điểm % |
| Recall attack | 83,90% ± 7,89 điểm % |

Đây là kết quả phục vụ chọn cấu hình, không phải test cuối độc lập. Bundle triển khai refit full 15.368 mẫu ở `training/checkpoint_4_pipeline/`, threshold **0,6216410227796889**. Hash SHA-256 kiểm đúng weights/preprocessing/default; chỉ load joblib tin cậy. Điểm ít tự tin nhất là FPR trên account mới: quantile train không bảo đảm FPR 0,5% khi benign đổi phân phối.

## Giới hạn vận hành

Một worker và queue RAM giúp thiết kế gọn, dễ kiểm tra; `fsync` từng flow ưu tiên phục hồi hơn throughput. Queue không thay durable ingress. Với tải 100 lần cần đo burst/capacity/disk trước, rồi cân nhắc broker bền vững, nhiều worker/partition và idempotent sink. Trước production cần retention/rotation, health/metrics/alerting, quản lý phiên bản/rollback model, theo dõi drift và hiệu chỉnh ngưỡng bằng nhãn mới.
