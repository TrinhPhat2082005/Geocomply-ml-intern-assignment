# Session risk scoring

Nhận từng session, tạo 67 feature và chấm điểm bằng Random Forest đã train. Có sẵn model và dữ liệu mẫu; không cần train lại.

## Cấu trúc repository

```text
Geocomply-ml-intern-assignment/
├── data/                                  # Dữ liệu gốc và dữ liệu đã chia
│   ├── sessions_train.csv
│   ├── stream_sessions.csv
│   ├── splited/                           # CSV train/validation/test từng vòng
│   └── splits/                            # Danh sách account trong từng phần
├── preprocess/
│   └── feature_engineering.ipynb          # Khảo sát và thiết kế feature
├── utils/
│   └── filter.py                          # Trích xuất 67 feature dùng chung
├── training/
│   ├── training.ipynb                     # Đánh giá model và refit bản triển khai
│   ├── data_exploration.ipynb             # Khảo sát account, dữ liệu và timing RF
│   ├── checkpoint_4_pipeline/             # RF, preprocessing, defaults, threshold
│   ├── artifacts/                         # Model, score và metric 5 lần chia
│   └── tests/
│       └── test_filter.py                 # Kiểm tra feature extractor
├── pipeline/
│   ├── config.json                        # Chọn model, kiểm hash và ngưỡng
│   ├── Dockerfile                         # Đóng gói môi trường và model
│   ├── src/                               # Source, queue, worker RF, HTTP, sink
│   └── test/                              # Clock ảo, HTTP demo, test pipeline
├── evaluation/                            # Output tạo khi chạy, không lưu Git
│   ├── output_clock_ao/                   # Kết quả clock ảo toàn file
│   └── output_replay/                     # Kết quả HTTP replay
├── requirements.txt                       # Dependency chung đã pin phiên bản
├── Makefile                               # Cài đặt, kiểm thử và chạy demo
├── docker.yml                             # Hai container inference/replay
├── PLAN.md                                # Thiết kế và quyết định xử lý dữ liệu
└── README.md                              # Hướng dẫn chung
```

## How to run

### Chạy bằng Docker Compose

Cần cài Git và **Docker Engine/Docker Desktop kèm Compose v2** trước. Mở Docker Desktop và chọn Linux containers nếu dùng Windows/macOS. Trên Linux, khởi động Docker Engine và cấp quyền dùng Docker cho tài khoản hoặc chạy lệnh với sudo. Kiểm tra `docker version` có cả Client/Server và `docker compose version` chạy được; Dockerfile không tự khởi động Engine.

```sh
git clone https://github.com/TrinhPhat2082005/Geocomply-ml-intern-assignment.git
cd Geocomply-ml-intern-assignment
docker version
docker compose version
docker compose -f docker.yml build inference
docker compose -f docker.yml run --rm tests
docker compose -f docker.yml up --abort-on-container-exit --exit-code-from replay --force-recreate inference replay
docker compose -f docker.yml down --remove-orphans
```

Lệnh `up` chạy đúng **hai container**: `replay` gửi HTTP và `inference` giữ queue/worker RF. Replay đợi healthcheck, gửi 100 flow, đợi đủ output/audit rồi thoát; Compose dừng container còn lại và trả exit code của replay. Output giữ lại trên host trong `evaluation/output_replay/`, đọc `REPORT.md` và `audit.json`.

Chạy clock ảo toàn file trong container bằng `docker compose -f docker.yml run --rm clock`; output ở `evaluation/output_clock_ao/`. `tests` và `clock` thuộc profile tools, chỉ chạy khi gọi riêng, không tự tạo thêm container trong demo hai service.

Các target Make tương đương: `make docker-build`, `make docker-test`, `make docker-run`, `make docker-clock`, `make docker-down`. Image gồm code, dữ liệu và RF đã train; không cần tải weights hay train lại. Chỉ một requirements.txt chung, nên image cũng chứa công cụ training/phân tích và lớn hơn image inference tối giản.

Dockerfile tạo image; `docker.yml` cấu hình các process, mạng nội bộ, healthcheck và volume. Cùng một image, hai lệnh chạy khác nhau; container replay không nạp RF. HTTP chỉ nằm trong mạng Compose, không publish cổng ra host mặc định.

**Trạng thái kiểm chứng:** 34 tests đã qua; cấu hình Compose đã được CLI kiểm tra; HTTP demo đã chạy bằng hai process Python độc lập trên Windows. Docker Engine máy phát triển lỗi 500/timeout, nên chưa xác nhận build/chạy container. Không coi kiểm tra YAML hoặc Python là bằng chứng container đã chạy.

### Chạy bằng Python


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

`training/tests/` chứa 7 test của feature extractor; `pipeline/test/` chứa 27 test của pipeline và HTTP. `make test` chạy cả 34 test. Chạy riêng phần training bằng `python -m unittest discover -s training/tests -p "test_*.py" -v`.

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

## Replay HTTP với nhiều flow

```text
Container replay                           Container inference
CSV → lịch phát → POST /sessions ── HTTP ─→ queue → worker RF → output
                  GET /status ←────────── số flow đã commit / trạng thái
```

Đoạn 100 dòng liên tiếp có span gốc ngắn nhất trong file là dòng **1.264–1.363**, vẫn dài khoảng **21,87 giờ**. Vì vậy demo mặc định giữ nguyên raw rows, timestamp và thứ tự, nhưng **giới hạn mỗi gap trên lịch phát ở 100 ms**; 100 flow được lên lịch trong 9,9 giây. Gap vốn ngắn hơn giới hạn sẽ được giữ. Đây là **demo nén thời gian**, không phải replay đúng nhịp gốc và không dùng để kết luận throughput/FPR production.

`selection.json` ghi đoạn nguồn, SHA-256, span gốc, lịch phát, số gap bị giới hạn. Đổi số flow/gap bằng CLI `--count` và `--gap-cap-seconds`; giá trị gap cap **0** giữ nguyên nhịp gốc, có thể mất hàng giờ. Không sửa `event_ts` để tạo feature.

Không có Docker vẫn thử cùng giao thức bằng hai process cục bộ:

```sh
python -m pipeline.test.demo --count 100 --gap-cap-seconds 0.1
```

Hoặc `make replay REPLAY_COUNT=100 GAP_CAP_SECONDS=0.1`. Để chạy riêng: terminal 1 dùng `python -m pipeline.src.http_server --port 8080`; terminal 2 dùng `python -m pipeline.test.http_replay --endpoint http://127.0.0.1:8080 --count 100 --gap-cap-seconds 0.1`. Dừng server sau khi demo xong. Thay endpoint bằng flag, không phụ thuộc hostname/port máy phát triển.

| HTTP endpoint | Ý nghĩa |
| --- | --- |
| `GET /health`, `GET /status` | Model/worker sẵn sàng, số flow nhận/commit, trạng thái lỗi hoặc hoàn tất. |
| `POST /sessions` | Envelope gồm run_id, sequence 1..N và raw_flow. HTTP 202 trả ngay khi nhận vào RAM hoặc lưu queue_full, không đợi inference. |
| `POST /finish` | Khai báo expected=N, chỉ chấp nhận khi đã nhận đủ sequence 1..N; worker tiếp tục xử lý queue. |

Client retry hữu hạn khi mất kết nối hoặc HTTP 5xx. Cùng run_id/sequence/payload được nhận diện để không enqueue/chấm/lưu lỗi hai lần; đổi payload cho sequence cũ bị từ chối. Flow đã lưu queue_full không tự chấm lại khi retry. HTTP body sai giao thức trả 400 và chưa được tính là session đã nhận; raw_flow sai dữ liệu trong envelope hợp lệ vẫn được xử lý/lưu Can_not_detect như bình thường.

**Ranh giới độ bền:** HTTP 202 chỉ xác nhận nhận vào RAM, không cam kết score đã ghi hoặc sống qua crash. Dedup chỉ trong một lượt process, không thay durable broker/idempotency store. Kết quả chỉ được coi là xong khi `/status` completed và audit pass. Server HTTP dùng thư viện chuẩn để demo, chưa phải HTTP gateway production.

`evaluation/output_replay/` có các file chung như clock, thêm `replay_segment.csv`, `selection.json`, `emissions.csv`, `client_summary.json`, `server_summary.json`. Mỗi lượt ghi lại thư mục tương ứng; không chạy đồng thời nhiều demo vào cùng output. Compose force-recreate server để bắt đầu run mới. Checkpoint HTTP chỉ phục vụ đối chiếu output của run; chưa hỗ trợ khôi phục queue HTTP sau crash. Resume file replay ở pipeline.src vẫn được giữ.

Latency của HTTP được tính từ **server nhận flow đến output đã ghi**, gồm queue/transform/RF/sink; không so sánh đồng hồ monotonic giữa container. `emissions.csv` đo riêng sai lệch lịch phát và thời gian nhận HTTP ACK ở phía gửi. Không gọi latency server này là thời gian từ event gốc đến score. Tổng thời gian client không bao gồm build image hoặc toàn bộ startup Compose; thời gian load model được ghi riêng.

Kết quả demo trên Windows: **100/100 score, 0 lỗi**, queue peak 1, khoảng **12,9 giây** gồm chờ server sẵn sàng; service mean khoảng 69,12 ms/flow, server latency P95 khoảng 80,12 ms. RF score khớp kết quả clock ảo trong sai số số thực. Các ca kiểm tra HTTP bổ sung gồm flow lỗi vẫn chạy tiếp, ACK không đợi RF, retry không trùng, queue đầy rồi nhận lại flow và giao thức lỗi không làm chết server.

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
