# Đánh giá pipeline

Tài liệu này giải thích **khái niệm, ý tưởng và chi tiết kỹ thuật** của clock ảo, HTTP replay và regression/fault tests. Hướng dẫn từ clone đến chạy và mở kết quả nằm trong [README gốc](../../README.md#how-to-run).

Tất cả lệnh bên dưới chạy từ **thư mục gốc repository**. Model đã có tại `training/checkpoint_4_pipeline/`; các phép đánh giá nạp weights và preprocessing có sẵn, không fit lại model hoặc học default từ stream.

## Hai phép đánh giá dùng để làm gì?

| | Clock ảo toàn file | HTTP replay |
| --- | --- | --- |
| Câu hỏi | Toàn bộ stream có được chấm đủ, đúng, xử lý missing và lưu kết quả không? Theo lịch gốc, queue/latency dự kiến ra sao? | Nguồn gửi độc lập có giao tiếp được với queue/worker qua HTTP, nhận ACK, đợi kết quả và lưu đủ output không? |
| Dữ liệu mặc định | Toàn bộ 4.430 flow. | 100 flow gốc liên tiếp. |
| Thời gian | Giữ timeline gốc, nhảy qua lúc không có việc; service thực sự được đo. | Đồng hồ thật; demo cap các gap dài ở 0,1 s để đủ nhiều flow trong khoảng ngắn. |
| RF/transform/sink | Chạy thật, từng flow. | Chạy thật, trong process/container inference. |
| Giới hạn chính | Không tái hiện đầy đủ OS scheduling, HTTP hoặc tranh chấp producer/sink. | Lịch mặc định đã nén, không đại diện nhịp traffic gốc hoặc tải tối đa. |
| Output trên host | `evaluation/output_clock_ao/` | `evaluation/output_replay/` |

Hai phép đo bổ sung cho nhau. Chấm toàn bộ file trong clock ảo không thay kiểm tra giao tiếp thật; HTTP demo ngắn không thay coverage toàn file.

## Clock ảo

### Ý tưởng

File stream trải gần **60 ngày**; chờ đủ gap bằng đồng hồ thật không phù hợp cho một lượt đánh giá. Khi worker và queue không còn việc, hệ mô phỏng nhảy tới timestamp của flow kế tiếp. Khi worker bận, các flow đến trên timeline vẫn phải vào queue giới hạn hoặc bị từ chối.

Ví dụ flow A đến ở giây 0, RF/transform/sink của A mất 0,08 giây thật. Nếu B đến ở giây 0,05 thì B phải chờ A; nếu C đến ở giây 3.600 và không còn việc thì timeline nhảy thẳng tới 3.600, không sleep một giờ.

### Cách thực hiện

1. Đọc record tăng dần từ CSV/JSONL và tính thời điểm đến tương đối từ `event_ts`.
2. Khi worker rảnh, xử lý ngay một flow bằng cùng feature builder, model và sink như runtime.
3. Đo thời gian service thật của flow đó, gồm transform, RF và ghi output/checkpoint. Dùng khoảng service này để xác định các flow nào đến khi worker đang bận.
4. Cho các flow đó vào queue; queue đầy chỉ lưu flow bị từ chối với `queue_full`. Khi worker rảnh, lấy tiếp từ queue.
5. Chỉ nhảy qua thời gian nhàn rỗi. Không bỏ toàn bộ sleep rồi đẩy CSV thành burst.

Timestamp thiếu được lên lịch tại mốc trước đó; raw timestamp giữ nguyên để transform áp dụng default. Timestamp đi lùi được clamp tại mốc trước và đếm riêng. Hai flow thiếu timestamp trong file hiện tại vẫn được xử lý.

Đây là **mô phỏng lịch một worker với thời gian service được đo thật**. Nó không mô phỏng đầy đủ tranh chấp ghi lỗi của producer, độ trễ mạng hoặc scheduling của OS. Code nằm ở [virtual.py](virtual.py), dùng [clock.py](../src/clock.py), [engine.py](../src/engine.py) và [sink.py](../src/sink.py).

### Lệnh và output

```sh
docker compose -f docker.yml run --rm clock
```

Hoặc trong môi trường Python đã cài requirements:

```sh
python -m pipeline.test.evaluate --mode clock
```

Output mặc định: **`evaluation/output_clock_ao/`**. Đổi vị trí hoặc queue khi chạy Python:

```sh
python -m pipeline.test.evaluate --mode clock --queue-size 1024 --output-root evaluation/run_02
```

Lệnh trên tạo `evaluation/run_02/output_clock_ao/`. CLI in tiến độ mỗi 500 flow. `REPORT.md` là điểm bắt đầu để đọc kết quả; `timings.csv` chứa từng flow.

## HTTP replay

### Ý tưởng

Tách nguồn gửi khỏi inference để flow có thể đến khi RF đang bận và kiểm tra giao tiếp, ACK, retry, queue và output bằng đồng hồ thật.

```text
replay container                         inference container
CSV → lịch gửi → POST /sessions ─HTTP──→ queue giới hạn
                                           ↓
                                  một worker: transform → RF
                                           ↓
                                      output + checkpoint
GET /status ←────────────────────── số flow đã commit
```

Hai container dùng cùng image nhưng chạy lệnh khác nhau; chỉ inference nạp RF. Trong Python demo, cùng thiết kế chạy bằng hai process OS. `tests` và `clock` trong Compose là các tool chạy riêng, không phải container luôn hoạt động trong demo hai service.

### Chọn đoạn và tạo lịch demo

Mặc định chọn **100 dòng liên tiếp có span gốc ngắn nhất**, hai đầu có timestamp hợp lệ. Với dữ liệu hiện tại, đó là dòng **1.264–1.363**, kéo dài khoảng **78.734,282 giây (21,87 giờ)**.

Để có demo ngắn và đủ nhiều flow:

- Giữ nguyên raw rows, timestamp, session ID và thứ tự.
- Tạo lịch gửi tương đối với mỗi gap bằng `min(gap_gốc, 0.1 giây)`; gap nhỏ hơn cap được giữ.
- Đoạn mặc định có 99 gap bị cap, nên lịch phát dài **9,9 giây**. Worker có thể cần thêm thời gian để lưu hết flow sau lần gửi cuối.

Đây là **demo nén thời gian**, không phải replay đúng nhịp gốc. Không sửa `event_ts` để tạo feature hoặc coi nhịp gửi demo là nhịp dữ liệu thật. `selection.json` lưu vị trí nguồn, SHA-256, raw span, demo span, hai lịch và số gap bị cap. Đặt `--gap-cap-seconds 0` sẽ giữ gap gốc và có thể chạy hàng giờ.

Nguồn lên lịch tại `monotonic_start + demo_due_s`, độc lập với lúc RF hoàn tất. Client chờ ACK nhập queue, không chờ score trước khi gửi flow kế tiếp. Nếu HTTP/retry bị chậm, lần phát thực tế có thể trễ lịch; sai lệch được ghi trong `emissions.csv`.

### Chạy bằng Docker

Sau khi build image theo README gốc:

```sh
docker compose -f docker.yml up --abort-on-container-exit --exit-code-from replay --force-recreate inference replay
```

Compose đợi healthcheck inference. Replay gửi đủ flow, gọi finish, đợi server complete rồi kiểm tra output. Khi replay thoát, Compose dừng inference; exit code lấy từ replay. Hai bên dùng chung volume `evaluation/` trên host ↔ `/output` trong container. Không publish cổng HTTP ra host mặc định.

`QUEUE_SIZE`, `REPLAY_COUNT`, `GAP_CAP_SECONDS` là biến cấu hình của Compose. Ví dụ Bash/Zsh:

```sh
REPLAY_COUNT=200 GAP_CAP_SECONDS=0.05 docker compose -f docker.yml up --abort-on-container-exit --exit-code-from replay --force-recreate inference replay
```

PowerShell:

```powershell
$env:REPLAY_COUNT = "200"
$env:GAP_CAP_SECONDS = "0.05"
docker compose -f docker.yml up --abort-on-container-exit --exit-code-from replay --force-recreate inference replay
Remove-Item Env:REPLAY_COUNT, Env:GAP_CAP_SECONDS
```

Output mặc định vẫn ở **`evaluation/output_replay/`**. Sao chép kết quả trước nếu muốn giữ lượt cũ. Không chạy hai lượt vào cùng thư mục output.

### Chạy bằng Python

Một lệnh tự khởi động server và sender thành hai process, rồi dừng server khi xong:

```sh
python -m pipeline.test.demo --count 100 --gap-cap-seconds 0.1
```

Đổi thư mục và queue:

```sh
python -m pipeline.test.demo --count 100 --gap-cap-seconds 0.1 --queue-size 1024 --output-root evaluation/run_02
```

Nếu cần quan sát riêng từng bên, mở hai terminal từ gốc repo. Terminal 1:

```sh
python -m pipeline.src.http_server --port 8080 --output-dir evaluation/output_replay
```

Terminal 2:

```sh
python -m pipeline.test.http_replay --endpoint http://127.0.0.1:8080 --count 100 --gap-cap-seconds 0.1 --output-root evaluation
```

Dừng server ở terminal 1 sau khi xong. Bắt đầu lượt mới bằng server mới; sender từ chối endpoint đã có dữ liệu run trước. Khi đổi `--output-root`, server và sender phải trỏ vào cùng thư mục `output_replay/` tương ứng.

### Giao thức và lỗi

| Endpoint | Ý nghĩa |
| --- | --- |
| `GET /health`, `GET /status` | Run ID, readiness, số flow nhận/commit, queue và trạng thái worker. |
| `POST /sessions` | Envelope gồm `run_id`, `sequence` 1..N và `raw_flow`. HTTP 202 báo nhận vào RAM hoặc đã lưu queue_full, chưa khẳng định có score. |
| `POST /finish` | Khai báo expected=N, chỉ chấp nhận khi đã nhận đủ sequence 1..N; worker xử lý đến khi lưu đủ kết quả. |

Client retry hữu hạn khi mất kết nối hoặc HTTP 5xx. Cùng run/sequence/payload được nhận diện để không enqueue/chấm/lưu lỗi hai lần; đổi payload cho sequence cũ bị từ chối. Flow đã lưu `queue_full` không được chấm lại chỉ vì client retry.

HTTP body sai giao thức trả 400 và chưa tính là session đã nhận. Dữ liệu flow lỗi trong envelope hợp lệ được ghi `Can_not_detect`, flow sau vẫn chạy. Queue đầy chỉ lưu raw flow bị từ chối, cảnh báo **“Có flow chưa được inference”**, queue cũ tiếp tục; flow sau được nhận khi có chỗ.

**HTTP 202 chỉ xác nhận nhận RAM.** Dedup chỉ trong cùng run; không khôi phục queue HTTP sau crash và không thay durable broker. Kết quả được coi là hoàn tất khi server báo completed và audit pass. Checkpoint HTTP dùng đối chiếu run; khả năng resume file nguồn thuộc `python -m pipeline.src`, không phải HTTP ingress. Server HTTP chuẩn Python dùng cho demo, chưa phải gateway production.

## Output và cách đọc kết quả

Đường dẫn dưới đây tính từ gốc repo. Sau khi chạy, bắt đầu bằng **`evaluation/RESULTS.md`**, rồi mở REPORT của chế độ cần xem.

Sau khi ghi báo cáo, CLI in trạng thái hoàn tất và đường dẫn `REPORT.md`, `scores.jsonl`, `timings.csv`. Compose đặt `PIPELINE_HOST_OUTPUT_ROOT=./evaluation` để thông báo chỉ đúng đường dẫn trên host thay cho `/output` trong container. `Done!` chỉ xuất hiện khi audit qua và không có flow lỗi; các trường hợp còn lại in `Completed with errors` hoặc `FAILED`.

| File trong thư mục của mỗi chế độ | Nội dung |
| --- | --- |
| `REPORT.md` | Kết quả tổng, coverage, tổng thời gian, queue peak, mean/P50/P95/P99/max từng bước. |
| `summary.json` | Cùng số liệu ở dạng máy đọc được; clock có thông tin môi trường, HTTP có tách client/server. |
| `audit.json` | Kiểm đủ record, không thiếu/trùng, đúng session/score/threshold/schema và giữ raw flow lỗi. |
| `scores.jsonl` | Mỗi dòng là một session đã chấm: score, prediction, missing metadata, model version và vị trí nguồn. |
| `errors.jsonl` | Raw flow không được chấm, type_error, stage và nguyên nhân. Không có lỗi thì file rỗng. |
| `timings.csv` | Thời gian từng flow, gồm transform, RF, sink, queue wait và hoàn tất. |
| `checkpoint.json` | Tiến độ output đã được ghi, không phải weights RF. |

Các file riêng của **`evaluation/output_replay/`**:

| File | Nội dung |
| --- | --- |
| `replay_segment.csv` | Bản sao raw 100 dòng được chọn. |
| `selection.json` | Vị trí nguồn, hash, lịch/span gốc và demo, số gap bị cap. |
| `emissions.csv` | Lịch/thực tế gửi, original source sequence, emission lag, HTTP ACK và trạng thái admission. |
| `server_summary.json` | Tổng hợp từ inference, model load và latency server. |
| `client_summary.json` | Số flow gửi, thời gian phía client, trạng thái hoàn tất và audit. |

Trong Docker, inference là writer duy nhất của score/errors/timings; sender ghi selection và báo cáo cuối sau khi server complete. Bind mount giữ output trên host sau `docker compose down`. Runtime output không commit vào Git; chạy lại ghi lại thư mục của chế độ đó.

### Schema score

```json
{"status":"ok","session_id":"example","risk_score":0.73,"prediction":1,"data_missing":["battery_level"],"threshold":0.6216410227796889,"model_version":"rf-simple-300-full-4aba1d3590a7","source_sequence":1}
```

Đây là ví dụ định dạng; output thật còn có `source_line`, `source_offset`. `prediction=1` khi score ≥ threshold. `data_missing` ghi tên feature phải fallback trước khi fill; metadata này không đưa vào RF. Sensor vắng bình thường đã có has_sensor, không bị coi là lỗi missing.

`source_sequence` là thứ tự record trong run. Với HTTP demo đó là 1..100; `original_source_sequence` trong emissions.csv đối chiếu với file gốc. Flow lỗi có score/prediction null và raw flow; `data_missing=null` nếu chưa transform.

### Các mốc thời gian có nghĩa gì?

| Metric | Diễn giải |
| --- | --- |
| `transform_ms` | Tạo 67 feature, default và missing metadata. |
| `inference_ms` | Kiểm input model và gọi RF để lấy score. |
| `sink_ms` | Ghi output, flush/fsync và checkpoint commit. |
| `service_ms` | Thời gian xử lý flow từ lúc worker bắt đầu đến output bền vững; gồm các bước trên và overhead điều phối. |
| `queue_wait_ms` | Từ lúc nhận flow đến lúc worker bắt đầu. |
| `end_to_end_ms` | Clock: từ lịch đến trên timeline logic tới output. HTTP: từ server admission tới output, không gồm toàn bộ hành trình từ nguồn. |
| `emission_lag_ms`, `http_ack_ms` trong emissions.csv | Độ trễ gửi so với lịch và thời gian chờ ACK ở phía client HTTP. |

Mốc monotonic giữa container không được so trực tiếp. `emission_lag_ms` trong timings.csv của HTTP được ghi 0 vì lịch tại server bắt đầu ở admission; muốn xem trễ phát phải đọc **emissions.csv**. Diagnostic CSV không nằm trong service, nhưng có trong wall time tổng.

Clock báo riêng wall time thật và timeline dữ liệu gần 60 ngày. Tổng lệnh không gồm import Python trước entry point. HTTP báo thời gian phía client và model load riêng; tổng client không bao gồm build image/toàn bộ startup Compose. Với local demo, client có thể chờ server khởi động; trong Compose, replay thường chỉ được chạy sau healthcheck.

P95 là mức mà 95% flow có latency không vượt quá trong lượt đo. Phân vị giữ toàn bộ record nếu không quá 100.000; lớn hơn dùng 100.000 record gần nhất, timing CSV vẫn ghi từng flow. Throughput của demo có cả thời gian chờ lịch phát, không phải capacity tối đa. Stream không có nhãn nên tỷ lệ cảnh báo **không phải FPR** và không tính ACC/F1/recall từ stream.

## Regression và fault tests

```sh
python -m pipeline.test.run_tests
```

Hoặc `docker compose -f docker.yml run --rm tests` / `make test` trong môi trường tương ứng. Kết quả ở **`evaluation/test_report.json`**, terminal phải có `Ran 34 tests ... OK`.

| Nhóm | Số ca | Ví dụ |
| --- | ---: | --- |
| `training/tests/test_filter.py` | 7 | Parse sensor/permission, schema, missing, lưu state và không học từ held-out. |
| `pipeline/test/test_pipeline.py` | 22 | Parity với RF/cache, default, lỗi model/transform/đĩa, queue full/nhận lại flow, checkpoint khác thứ tự, resume. |
| `pipeline/test/test_http.py` | 5 | ACK không đợi RF, retry không trùng, overflow/nhận lại flow, bad flow/request, lịch cap không sửa raw timestamp. |

Một số ca dùng backend giả hoặc worker bị chặn có chủ đích để tạo lỗi/overflow ổn định; test parity và demo dùng RF thật. Các ca này kiểm hành vi code, không phải 34 lần đánh giá accuracy hoặc bằng chứng container đã chạy.

`python -m pipeline.test.reproduce` tạo bản export tối thiểu ở thư mục mới, chạy tests và HTTP demo 20 flow bằng interpreter hiện có. Log ở `evaluation/reproducibility/`; phép này kiểm packaging/path, không tự cài môi trường mới hoặc chứng minh Docker/Linux.

## Kết quả đã đo và giới hạn

| Phép đo trên Windows | Clock ảo | HTTP demo hai process |
| --- | ---: | ---: |
| Flow có score / lỗi | 4.430 / 0 | 100 / 0 |
| Tổng thời gian lệnh | 361,96 s | 12,89 s |
| Service mean | 81,19 ms/flow | 69,12 ms/flow |
| Latency P95 theo định nghĩa từng chế độ | 138,58 ms | 80,12 ms |
| Queue peak / capacity | 1 / 1.024 | 1 / 1.024 |

Đây là các lượt đo trên máy phát triển, khác tập con và điều kiện chạy; không coi chênh lệch giữa hai cột là kiến trúc này nhanh hơn kiến trúc kia. Đề không có SLA số cụ thể. Chưa đo capacity tối đa hoặc tải production 100×; cần load/burst test, theo dõi disk/queue và durable ingress để mở rộng.

Đã kiểm chứng cài requirements vào virtualenv mới, 34 tests, HTTP demo, bản export và fresh clone trên cùng Windows host. Compose config đã qua CLI; **Docker Engine máy phát triển không hoạt động nên build/run container chưa được xác nhận**.
