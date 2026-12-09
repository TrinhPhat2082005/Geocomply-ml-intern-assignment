# Session risk scoring

Nhận từng session, tạo 67 feature và chấm điểm bằng Random Forest đã train. Có sẵn model và dữ liệu mẫu; không cần train lại.

**Thiết kế chi tiết và lý do thiết kế: đọc [PLAN.md](PLAN.md).**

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
│       └── README.md                      # Khái niệm, ý tưởng và chi tiết đánh giá
├── evaluation/                            # Output tạo khi chạy, không lưu Git
│   ├── output_clock_ao/                   # Kết quả clock ảo toàn file
│   └── output_replay/                     # Kết quả HTTP replay
├── requirements.txt                       # Dependency chung đã pin phiên bản
├── Makefile                               # Cài đặt, kiểm thử và chạy demo
├── docker.yml                             # Hai container inference/replay
├── PLAN.md                                # Thiết kế và quyết định xử lý dữ liệu
└── README.md                              # Hướng dẫn chung
```

## Pipeline

```text
                                                               +----------------+
                                                               | Model artifact |
                                                               | (load once)    |
                                                               +----------------+
                                                                        |
                                                                        v
+----------------+   +----------------+   +----------------+   +----------------+   +----------------+
| Session in     |-->| Bounded queue  |-->| Features       |-->| RF model       |-->| Sink           |
| (file / HTTP)  |   | (RAM, 1024)    |   | 67, defaults   |   | score + label  |   | fsync + ckpt   |
+----------------+   +----------------+   +----------------+   +----------------+   +----------------+
                              | full               | unrecoverable                           |
                              v                    v                                         v
                        +----------------------------------+                           scores.jsonl
                        | errors.jsonl                     |
                        +----------------------------------+
```

Một worker giữ RF trong bộ nhớ và xử lý ngay từng flow qua queue giới hạn. Flow không vào được queue được lưu riêng với `type_error=queue_full`; flow lỗi không phục hồi được dùng `Can_not_detect`. Các flow khác tiếp tục được xử lý. Model/config/nguồn hoặc nơi lưu trữ lỗi nghiêm trọng được báo thành lỗi vận hành.

Chỉ dẫn về khái niệm clock ảo, ý tưởng HTTP replay, thuật toán lên lịch, cơ chế retry, danh sách output, schema và cách đọc timing nằm trong **[pipeline/test/README.md](pipeline/test/README.md)**.

## How to Run

Hướng dẫn dưới đây chạy bằng **Docker Compose**, từ lúc clone đến khi có file kết quả trên máy. Model RF đã nằm trong repository tại `training/checkpoint_4_pipeline/`; các lệnh này nạp model có sẵn, không train lại.

### 0. Chuẩn bị

Cài **Git** và **Docker Desktop** (Windows/macOS), hoặc **Docker Engine kèm Compose v2** (Linux). Máy cần internet để tải image và dependency ở lần build đầu.

Mở Docker Desktop, chọn Linux containers và đợi Engine chạy. Trên Linux, Docker Engine phải được khởi động và tài khoản phải có quyền dùng Docker. Kiểm tra trong terminal:

```sh
git --version
docker version
docker compose version
```

`docker version` phải hiển thị cả **Client** và **Server**. Nếu báo không kết nối được Docker daemon/Engine, khởi động Docker trước khi làm tiếp. Không cần cài Python trên host khi chọn cách chạy Docker.

### 1. Clone và mở đúng thư mục

```sh
git clone https://github.com/TrinhPhat2082005/Geocomply-ml-intern-assignment.git
cd Geocomply-ml-intern-assignment
```

Chạy **tất cả lệnh tiếp theo trong thư mục này**, nơi có `docker.yml`, `Makefile` và `README.md`. Các lệnh Docker bên dưới dùng được trong PowerShell, Bash hoặc Zsh.

### 2. Build image

```sh
docker compose -f docker.yml build inference
```

Bước này cài dependency, copy code, dữ liệu và model vào image. Lần đầu có thể mất vài phút tùy mạng/máy. Sau khi build thành công, cả replay và inference dùng chung image này với hai lệnh chạy khác nhau. Bước build chưa tạo score.

### 3. Kiểm tra code trước khi chạy demo

```sh
docker compose -f docker.yml run --rm tests
```

Kết quả mong đợi ở cuối terminal:

```text
Ran 34 tests ...
OK
```

Chi tiết được lưu tại **`evaluation/test_report.json` trên máy host**. Đây là regression/fault tests của feature extractor, pipeline và HTTP; chưa phải kết quả chấm toàn bộ stream.

### 4. Chạy demo HTTP replay — 100 flow

```sh
docker compose -f docker.yml up --abort-on-container-exit --exit-code-from replay --force-recreate inference replay
```

Lệnh khởi chạy hai container: `inference` nạp RF và chờ nhận flow; `replay` đợi inference sẵn sàng rồi gửi 100 flow qua HTTP. Replay đợi kết quả được lưu, kiểm tra đủ/đúng/không trùng rồi kết thúc; Compose dừng container còn lại. Không cần mở terminal thứ hai hoặc gọi API thủ công.

Demo mặc định giới hạn gap trên lịch phát ở 100 ms để hoàn thành nhanh; raw timestamp trong dữ liệu giữ nguyên. Đây là demo nén thời gian. Khái niệm và cách chọn đoạn được giải thích ở [pipeline/test/README.md](pipeline/test/README.md).

Kết quả mong đợi: **100 flow nhận được score, 0 lỗi, audit pass**. Thời gian phụ thuộc máy; lượt Python đã đo khoảng 13 giây, không tính build image.

Terminal sẽ in thông báo hoàn tất và đường dẫn trên host:

```text
Done! HTTP replay completed; audit PASS. 100/100 flows scored; 0 errors.
Results on host (relative to repository root):
  Result: evaluation/output_replay/RESULT.md
  Scores: evaluation/output_replay/scores.jsonl
  Timing: evaluation/output_replay/timings.csv
```

Sau khi lệnh kết thúc, mở các file này trên host:

| Muốn xem gì? | File cần mở |
| --- | --- |
| Kết quả chung, tổng thời gian, latency từng bước | **`evaluation/output_replay/RESULT.md`** |
| Score và prediction của từng session | `evaluation/output_replay/scores.jsonl` |
| Từng flow mất bao lâu | `evaluation/output_replay/timings.csv` |
| Flow nào không chấm được và nguyên nhân | `evaluation/output_replay/errors.jsonl` |
| Kiểm tra thiếu/trùng, đúng ID/score/ngưỡng | `evaluation/output_replay/audit.json` |

`errors.jsonl` rỗng là bình thường khi không có lỗi. File `summary.json` cùng thư mục chứa số liệu máy đọc được. Hãy bắt đầu bằng **RESULT.md** nếu chỉ muốn xem pipeline xử lý ra sao.

### 5. Chạy clock ảo — toàn bộ 4.430 flow

```sh
docker compose -f docker.yml run --rm clock
```

Bước này chấm toàn bộ stream bằng RF thật và bỏ qua các khoảng nhàn rỗi trên timeline mô phỏng. Không phải đợi gần 60 ngày theo thời gian dữ liệu. Lệnh có thể mất vài phút; terminal in tiến độ mỗi 500 flow.

Kết quả mong đợi: **4.430 score, 0 lỗi, audit pass**. Mở **`evaluation/output_clock_ao/RESULT.md`** trên host. Score, timing từng flow, lỗi, summary và audit nằm cùng thư mục, với tên file tương tự bước 4.

Khi xong, terminal cũng in `Done! Virtual clock completed` và các đường dẫn kết quả. Nếu có flow lỗi hoặc audit không qua, thông báo sẽ ghi rõ trạng thái đó thay vì báo thành công toàn bộ.

Hai phép đánh giá ghi vào hai thư mục riêng, nên chạy clock không ghi đè HTTP replay. Xem [tài liệu đánh giá](pipeline/test/README.md) để hiểu clock ảo kiểm chứng được gì và các giới hạn của nó.

### 6. Xem tổng hợp và dọn container

Sau các bước trên, mở **`evaluation/RESULT.md`** để xem tổng hợp những phép đánh giá đã chạy. Các file nằm trong thư mục repository vừa clone trên máy bạn:

```text
evaluation/
├── RESULT.md
├── test_report.json
├── output_replay/
│   ├── RESULT.md
│   ├── scores.jsonl
│   ├── timings.csv
│   ├── audit.json
│   └── ...
└── output_clock_ao/
    ├── RESULT.md
    ├── scores.jsonl
    ├── timings.csv
    ├── audit.json
    └── ...
```

Compose gắn `evaluation/` của host vào `/output` trong container, nên file vẫn còn sau khi container dừng. Output được tạo khi chạy, không có sẵn trong Git. Chạy lại một chế độ sẽ ghi lại output của chế độ đó; sao chép thư mục kết quả trước nếu muốn giữ lượt cũ.

Dọn container và network:

```sh
docker compose -f docker.yml down --remove-orphans
```

Lệnh dọn này giữ nguyên dữ liệu trong `evaluation/` trên host.

### Dùng Make thay cho lệnh Docker dài

Nếu máy đã có GNU Make, các target dưới đây gọi đúng các bước tương ứng; vẫn cần Docker Engine đang chạy.

| Bước | Target |
| --- | --- |
| Build image | `make docker-build` |
| 34 regression/fault tests | `make docker-test` |
| HTTP demo 100 flow | `make docker-run` |
| Clock ảo toàn stream | `make docker-clock` |
| Dọn container/network | `make docker-down` |

### Chạy bằng Python khi không dùng Docker

Chỉ cần clone theo bước 1, sau đó chuẩn bị **Python 3.12** theo hệ điều hành. Không cần thực hiện các bước build/container ở trên.

**Windows PowerShell** — dùng trực tiếp Python của virtualenv, không cần activate:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m pip check
.\.venv\Scripts\python.exe -m pipeline.test.run_tests
.\.venv\Scripts\python.exe -m pipeline.test.demo
.\.venv\Scripts\python.exe -m pipeline.test.evaluate --mode clock
```

**Linux/macOS**:

```sh
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip check
python -m pipeline.test.run_tests
python -m pipeline.test.demo
python -m pipeline.test.evaluate --mode clock
```

Các lệnh Python lưu output tại **cùng các đường dẫn `evaluation/` như Docker**. HTTP demo tự mở hai process cục bộ rồi dừng server khi xong. Trong môi trường Python đã activate, `make test`, `make replay`, `make clock` tương ứng ba lệnh cuối.

## Kết quả chạy

Kết quả từ lượt chạy theo đúng hướng dẫn ở trên, để đối chiếu khi chạy lại:

| | Clock ảo — toàn stream | HTTP replay — demo 100 flow |
| --- | ---: | ---: |
| Flow có score / lỗi | 4.430 / 0 | 100 / 0 |
| Audit (đủ, không trùng, đúng ID/score/ngưỡng) | PASS | PASS |
| Flow dùng giá trị mặc định cho ít nhất một feature | 499 | 9 |
| Session bị cảnh báo (score ≥ ngưỡng) | 219 (4,9%) | 4 |
| Thời gian xử lý một flow, mean / P95 | 124 / 141 ms | 130 / 142 ms |
| Latency end-to-end P95 | 141 ms | 3.039 ms |
| Queue peak / capacity | 1 / 1.024 | 24 / 1.024 |
| Tổng thời gian lệnh | 555 s | 13,2 s |

Số liệu đo bằng Docker trên WSL2 nên thời gian sẽ khác theo máy. Ở HTTP demo, khoảng cách giữa các flow bị nén còn 0,1 s, ngắn hơn thời gian xử lý khoảng 130 ms, nên flow đến nhanh hơn worker xử lý: queue tăng tới 24 và latency end-to-end lên khoảng 3 s, nhưng không flow nào bị mất. Đây là tình huống consumer không theo kịp được kiểm chứng thực tế. Stream không có nhãn nên 219 cảnh báo không phải tỷ lệ báo nhầm.

## Assumptions

Các con số và quyết định trong repository đều dựa trên khảo sát dữ liệu thực tế, không chọn tùy ý. Những tỷ lệ và mốc thời gian liên quan đến vận hành stream, chẳng hạn khoảng cách thời gian giữa hai flow liên tiếp (gap time), được xem là hợp lý dựa trên số liệu tính trực tiếp từ `stream_sessions.csv`. Còn các quyết định về xử lý feature và cách chia dữ liệu để đánh giá model đều xuất phát từ khảo sát `sessions_train.csv`, trình bày trong [preprocess/feature_engineering.ipynb](preprocess/feature_engineering.ipynb) và [training/data_exploration.ipynb](training/data_exploration.ipynb).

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
