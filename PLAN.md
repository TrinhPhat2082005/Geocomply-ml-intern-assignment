# Kế hoạch thực hiện

## Preprocess data

### Feature Engineering

Đã hoàn thành thiết kế cột gốc → feature theo các phương án đã chốt trong các bảng dưới đây. Hàm trích xuất nằm trong [utils/filter.py](utils/filter.py); notebook khảo sát là [feature_engineering.ipynb](preprocess/feature_engineering.ipynb). Đã tích hợp inference qua [pipeline/src/features.py](pipeline/src/features.py).

Artifact được lưu theo thành phần trong [training/artifacts/README.md](training/artifacts/README.md): model, preprocessing, score, kết quả đánh giá, thống kê chia dữ liệu và phân tích. Bundle RF full-data chạy độc lập nằm trong `training/checkpoint_4_pipeline/`; báo cáo pipeline hiện tại nằm trong [evaluation/](evaluation/README.md).

**Tổng cộng: 67 feature đầu vào model** — 66 feature từ thiết kế Feature Engineering ban đầu và 1 cờ bổ sung ở bước xử lý missing.

- **15 feature số** giữ trực tiếp từ cột gốc.
- **48 feature được tách/tạo:** 2 từ `event_ts`, 32 từ `sensor_payload`, 11 từ `granted_permissions`, 3 từ `client_ua`.
- **3 feature categorical** từ `connection_type`, `os_family`, `app_build_channel`; mỗi cột vẫn là một feature, không one-hot ở bước này.
- **1 cờ missing:** `missing_sensor_consist`, được tạo trước khi fill `sensor_consistency`.

Không tính `label`, `session_id`, `account_id` hoặc timestamp thô vào 67 feature. `label` là mục tiêu `y`; `session_id` và timestamp thô có thể được giữ riêng làm metadata theo phương án đã chốt.

**Bảng cột gốc → feature đầu ra**

Các cột số “giữ trực tiếp” được giữ về nội dung và tên feature; ép kiểu, xử lý missing và scale thuộc các bước sau. Trong tên feature permission, dấu `.` được thay bằng `_`, ví dụ `loc.fine` → `has_loc_fine`.

| Cột gốc | Feature đầu vào model | Số feature | Cách chuyển đổi |
| --- | --- | ---: | --- |
| `session_id` | Không đưa vào model | 0 | Giữ riêng làm metadata để truy vết và xuất kết quả |
| `account_id` | Không đưa vào model | 0 | Loại khỏi feature đầu vào |
| `event_ts` | `day_of_week`, `quarter_of_year` | 2 | Tách ngày trong tuần và quý trong năm theo UTC |
| `sensor_payload` | `has_accel`, `accel_mean`, `accel_var`, `accel_n`<br>`has_baro`, `baro_mean`, `baro_var`, `baro_n`<br>`has_grav`, `grav_mean`, `grav_var`, `grav_n`<br>`has_gyro`, `gyro_mean`, `gyro_var`, `gyro_n`<br>`has_light`, `light_mean`, `light_var`, `light_n`<br>`has_mag`, `mag_mean`, `mag_var`, `mag_n`<br>`has_prox`, `prox_mean`, `prox_var`, `prox_n`<br>`has_rot`, `rot_mean`, `rot_var`, `rot_n` | 32 | 8 sensor × (1 cờ hiện diện + 3 thống kê) |
| `granted_permissions` | `has_accounts`, `has_camera`, `has_contacts`<br>`has_loc_coarse`, `has_loc_fine`, `has_net_state`<br>`has_phone_state`, `has_sms`, `has_storage_read`, `has_wifi_state`<br>`permission_code_sum` | 11 | 10 cờ quyền hiện diện + 1 tổng mã quyền |
| `client_ua` | `ver_idx_0`, `ver_idx_1`, `ver_idx_2` | 3 | Tách major, minor, patch của phiên bản ứng dụng |
| `handshake_ms` | `handshake_ms` | 1 | Giữ trực tiếp |
| `retry_count` | `retry_count` | 1 | Giữ trực tiếp |
| `sensor_consistency` | `sensor_consistency`, `missing_sensor_consist` | 2 | Giữ giá trị thật; nếu thiếu thì fill median từ train và đặt cờ missing = 1, không thiếu thì cờ = 0 |
| `session_duration_s` | `session_duration_s` | 1 | Giữ trực tiếp |
| `scan_duration_ms` | `scan_duration_ms` | 1 | Giữ trực tiếp |
| `visible_network_count` | `visible_network_count` | 1 | Giữ trực tiếp |
| `battery_level` | `battery_level` | 1 | Giữ trực tiếp |
| `storage_free_ratio` | `storage_free_ratio` | 1 | Giữ trực tiếp |
| `ram_used_ratio` | `ram_used_ratio` | 1 | Giữ trực tiếp |
| `process_count` | `process_count` | 1 | Giữ trực tiếp |
| `step_ratio` | `step_ratio` | 1 | Giữ trực tiếp |
| `hour_of_day` | `hour_of_day` | 1 | Giữ trực tiếp; không tạo thêm feature giờ từ `event_ts` |
| `connection_type` | `connection_type` | 1 | Mã hóa categorical |
| `os_family` | `os_family` | 1 | Mã hóa categorical |
| `app_build_channel` | `app_build_channel` | 1 | Mã hóa categorical |
| `noise_a` | `noise_a` | 1 | Giữ trực tiếp |
| `noise_b` | `noise_b` | 1 | Giữ trực tiếp |
| `noise_c` | `noise_c` | 1 | Giữ trực tiếp |
| `label` | Không đưa vào feature; giữ làm `y` | 0 | Nhãn huấn luyện, không có trong stream |
| **Tổng** | **Feature đầu vào model** | **67** | **Không tính nhãn và metadata** |

**Bảng quy tắc xử lý đã chốt**

Chỉ liệt kê các cột bị loại, tách cấu trúc hoặc mã hóa; không lặp lại 15 cột số giữ trực tiếp.

| Cột gốc | Cách xử lý |
| --- | --- |
| `session_id` | Loại khỏi feature đầu vào. Giữ metadata để truy vết lỗi, ghép kết quả và xuất cùng điểm rủi ro. |
| `account_id` | Loại khỏi feature đầu vào model. |
| `event_ts` | Tách `day_of_week` và `quarter_of_year` theo UTC. Loại timestamp thô khỏi model, giữ riêng làm metadata. Quy tắc khi timestamp thiếu thuộc bước Fix missing values. |
| `sensor_payload` | Dùng 8 parser regex độc lập cho `accel`, `baro`, `grav`, `gyro`, `light`, `mag`, `prox`, `rot`. Nếu đọc đủ ba giá trị số `mean`, `var`, `n` của sensor thì `has_<sensor> = 1` và giữ các giá trị thật. Nếu không tìm thấy hoặc đọc không đủ thì `has_<sensor> = 0` và cả ba thống kê bằng **0**. Một parser thất bại không ảnh hưởng sensor khác; giữ được sensor hoàn chỉnh ngay cả khi JSON tổng thể bị lỗi. Chấp nhận gộp vắng mặt và đọc lỗi; không thêm cờ lỗi riêng. |
| `granted_permissions` | Tách theo `;`, không phân biệt thứ tự, mỗi quyền chỉ tính một lần trong mỗi phiên. Tạo 10 cờ `has_<permission>`: có = **1**, vắng = **0**. Với mỗi quyền, tính tỷ số **tỷ lệ xuất hiện trong nhãn 1 / tỷ lệ xuất hiện trong nhãn 0** của phần train; xếp tăng dần và gán mã 1–10 từ tỷ số chưa làm tròn. Nếu bằng nhau thì xếp theo tên quyền. `permission_code_sum` bằng tổng các mã quyền có mặt. Chấp nhận tổ hợp khác nhau có cùng tổng. Lưu bảng mã và dùng cùng bảng cho train/stream. Khi đánh giá, chỉ học bảng mã từ phần train của từng lần chia, không dùng nhãn test. |
| `client_ua` | Dùng regex theo 3 dạng chuỗi đã quan sát hoặc bắt trực tiếp cấu trúc số `major.minor.patch`. Tạo `ver_idx_0` = major, `ver_idx_1` = minor, `ver_idx_2` = patch; ví dụ `5.4.2` → `5`, `4`, `2`. Bỏ thông tin OS và kênh bản dựng vì đã trùng với `os_family`, `app_build_channel` sau chuẩn hóa chữ hoa/thường. Bỏ tên ứng dụng cố định `GCApp` và chuỗi `client_ua` thô. |
| `connection_type` | `wifi` = **0**, `cellular` = **1**, `ethernet` = **2**, `unknown` = **3**. Lưu bảng mã và dùng nhất quán cho train/stream. **Khai báo categorical khi train**, không coi mã là đại lượng số hoặc thứ bậc. `unknown` là danh mục riêng. |
| `os_family` | `os_a` = **0**, `os_b` = **1**, `os_c` = **2**. Lưu bảng mã và dùng nhất quán cho train/stream. **Khai báo categorical khi train**, không coi mã là đại lượng số hoặc thứ bậc. |
| `app_build_channel` | `stable` = **0**, `beta` = **1**, `internal` = **2**. Lưu bảng mã và dùng nhất quán cho train/stream. **Khai báo categorical khi train**, không coi mã là đại lượng số hoặc thứ bậc. |

### Fix missing values

Đã triển khai các quy tắc đặc biệt trong `utils/filter.py` và tái dùng qua `pipeline/src/features.py`. Khi inference, các cột số dùng **mean/median từ phần train của model** theo bảng tại mục Build pipeline. Giữ 67 feature và chỉ cờ `missing_sensor_consist` hiện có; không thay đổi cách trích xuất trong training.

**Bảng quy tắc xử lý missing**

| Feature | Cách xử lý | Phạm vi áp dụng |
| --- | --- | --- |
| `day_of_week` | Nếu `event_ts` trống thì đặt `day_of_week = 0`. | Chỉ tại bước tiền xử lý đầu vào khi pipeline chấm điểm, trước khi gọi model; không áp dụng trong training. |
| `quarter_of_year` | Nếu `event_ts` trống thì đặt `quarter_of_year = 0`. | Chỉ tại bước tiền xử lý đầu vào khi pipeline chấm điểm, trước khi gọi model; không áp dụng trong training. |
| `handshake_ms` | Nếu là `N/A` hoặc thiếu/không hợp lệ thì dùng median đã lưu; bundle full train hiện dùng **60,12**. | Chỉ tại bước tiền xử lý đầu vào khi pipeline chấm điểm, trước khi gọi model; không áp dụng trong training. |
| `retry_count` | Nếu là `-`, thiếu hoặc không đọc được thì dùng median đã lưu; bundle full train hiện dùng **1**. | Chỉ tại bước tiền xử lý đầu vào khi pipeline chấm điểm, trước khi gọi model; không áp dụng trong training. |
| `sensor_consistency` | Fill bằng median đã học và lưu từ phần train. Tạo `missing_sensor_consist` từ giá trị gốc trước khi fill: **0 = không thiếu**, **1 = thiếu và được fill**. Có giá trị thật thì giữ nguyên, kể cả 0. Khi pipeline chạy, nếu thiếu thì dùng ngay median đã lưu và đặt cờ = 1; không thiếu thì cờ = 0. | Training, validation/test và pipeline chấm điểm. |
| `battery_level` | Fill bằng median đã học và lưu từ phần train; có giá trị thật thì giữ nguyên. Khi pipeline chạy, dùng lại median đã lưu. | Training, validation/test và pipeline chấm điểm. |

**Cách học và lưu median:** Chia dữ liệu trước, chỉ dùng các giá trị không thiếu của phần train để tính median. Lưu hai median cùng artifact preprocessing và dùng lại cho train/test/stream; không tính lại trên batch stream. Median trên toàn bộ train hiện tại để tham khảo: `sensor_consistency` = **0,845**, `battery_level` = **0,582**.

**Feature bổ sung:** `missing_sensor_consist` nâng tổng đầu vào từ 66 lên **67 feature**. Các feature chỉ thiếu ở stream được xử lý khi pipeline chạy; train hiện không thiếu `day_of_week`, `quarter_of_year`, `handshake_ms`, `retry_count`.

### Feature scale

Không scale với RF, XGBoost và LightGBM. Giữ các cờ 0/1; ba cột categorical vẫn phải được mã hóa/khai báo đúng. RF dùng one-hot nội bộ, XGBoost/LightGBM dùng categorical.

## Training model

### Split data

**Đã chốt:** Dùng toàn bộ **15.368 session** (14.722 benign, 646 attack), chia **theo account gần 8:1:1 và lặp 5 lần**. Đây là repeated group splitting, không phải K-fold chuẩn. Trong mỗi vòng, account chỉ thuộc một trong train/validation/test.

**Lý do chia theo account:** pattern hành vi bình thường của mỗi account vốn đã khác nhau. Ảnh t-SNE trong [data_exploration.ipynb](training/data_exploration.ipynb) (10 account benign, 80 session/account, mỗi account một màu) cho thấy session benign tụ thành cụm theo account: trước khi giảm chiều, **43,79%** trong 15 láng giềng gần nhất thuộc cùng account, so với **9,87%** khi xáo trộn nhãn account. Nếu chia ngẫu nhiên theo session, cùng một account nằm ở cả train và test, model đã thấy pattern của account đó nên FPR sẽ lạc quan. Chia theo account để đánh giá **FPR còn giữ được bao nhiêu khi chấm các account khác với account train**, đúng với stream thật (account hoàn toàn mới so với file train).

![t-SNE session benign theo account](training/artifacts/analysis/tsne/benign_accounts_tsne.png)

| Nhóm account | Quy ước | Tổng account | Train mỗi vòng | Validation | Test |
| --- | --- | ---: | ---: | ---: | ---: |
| Attack chủ đạo | `n_attack > n_benign` | 6 | 4 | 1 | 1 |
| Benign chủ đạo | `n_benign >= n_attack` | 134 | 108 | 13 | 13 |
| **Tổng** | Giữ nguyên nhãn từng sample | **140** | **112** | **14** | **14** |

Tỷ lệ account đúng 8:1:1; số dòng và tỷ lệ nhãn có thể lệch nhẹ. Không dùng `account_id` làm feature.

**Quy tắc tái lập:** Shuffle 6 account attack chủ đạo một lần bằng seed 42 thành `a`. Vòng `i=0..4`: test `a[i]`, validation `a[(i+1)%6]`, train 4 account còn lại. Với account benign chủ đạo, shuffle danh sách đã sort bằng seed `42+i`, lấy 108 train / 13 validation / 13 test. Lưu membership trước khi fit; dùng cùng membership cho cả 9 cấu hình.

| Vòng | Account attack chủ đạo ở val | Account attack chủ đạo ở test | Dòng train | Dòng val | Dòng test |
| ---: | --- | --- | ---: | ---: | ---: |
| 1 | `acct_0053` | `acct_0071` | 12.381 | 1.499 | 1.488 |
| 2 | `acct_0145` | `acct_0053` | 12.218 | 1.578 | 1.572 |
| 3 | `acct_0107` | `acct_0145` | 12.306 | 1.528 | 1.534 |
| 4 | `acct_0015` | `acct_0107` | 12.349 | 1.464 | 1.555 |
| 5 | `acct_0003` | `acct_0015` | 12.289 | 1.625 | 1.454 |

Account có thể đổi vai trò giữa các vòng. Năm vòng test bao phủ **5/6 account attack chủ đạo** và **57 account/6.140 dòng duy nhất**; `acct_0003` tham gia train/val. Không có tập test cuối cố định riêng.

Membership: [account_repeated_811_v3.csv](data/splits/account_repeated_811_v3.csv). Quy tắc và hash đầu vào: [evaluation_protocol.json](training/evaluation_protocol.json).

### Design model

- Dùng **67 feature**, không scale. RF one-hot categorical nội bộ; XGBoost/LightGBM dùng categorical.
- Median và bảng mã permission chỉ học từ train của từng vòng, rồi áp dụng nguyên trạng cho train/val/test.
- Dùng 3 model, mỗi model 3 cấu hình; tổng **9 cấu hình × 5 vòng = 45 model**.

| Model | Cấu hình | Tham số thay đổi |
| --- | --- | --- |
| RF | baseline | `max_depth=12`, `min_samples_leaf=2` |
| RF | simple | `max_depth=8`, `min_samples_leaf=5` |
| RF | flexible | `max_depth=16`, `min_samples_leaf=2` |
| XGBoost | baseline | `max_depth=4`, `min_child_weight=3` |
| XGBoost | simple | `max_depth=3`, `min_child_weight=8` |
| XGBoost | flexible | `max_depth=6`, `min_child_weight=3` |
| LightGBM | baseline | `num_leaves=15`, `max_depth=6`, `min_child_samples=30` |
| LightGBM | simple | `num_leaves=7`, `max_depth=4`, `min_child_samples=60` |
| LightGBM | flexible | `num_leaves=31`, `max_depth=7`, `min_child_samples=20` |

Mỗi model có 300 cây, seed `42+i`. RF dùng `class_weight=balanced`; hai model boosting dùng trọng số attack bằng số benign/attack trong train, learning rate 0,05. Các tham số cố định được ghi trong protocol; không early stopping hoặc inner CV.

### Tuning parameters

1. Fit preprocessing và model trên train của vòng.
2. Giữ nguyên model, đối chiếu **hai cách đặt ngưỡng**:

| Cách đặt ngưỡng | Dữ liệu dùng tính | Quy tắc |
| --- | --- | --- |
| **Max F1 trên val** | Score và nhãn validation | Chọn ngưỡng tối đa F1 attack; nếu hòa, chọn ngưỡng cao nhất. |
| **FPR tham chiếu 0,5% trên train** | Score benign của chính train đã fit | Lấy quantile **0,995**, nội suy `linear`. Đây là tham chiếu trong mẫu; FPR thực tế trên account mới có thể cao hơn. |

3. Với mỗi ngưỡng, dự đoán attack khi `score >= threshold`, rồi đánh giá trên test của vòng. Không dùng nhãn test để tính ngưỡng, không fit lại model sau khi đặt ngưỡng.
4. Lưu model, preprocessing, schema feature, score train/val/test và ngưỡng. Thay cách đặt ngưỡng trên cùng score đã lưu không cần train lại.

### Evaluation

**Bốn metric chính:** ACC, F1, FPR thực tế và Recall attack. Báo từng vòng và **trung bình ± độ lệch chuẩn mẫu (`ddof=1`) qua 5 vòng**, cho từng cấu hình và cách đặt ngưỡng. Độ lệch chuẩn thể hiện dao động giữa các lần chia, không phải khoảng tin cậy 95%.

- Xếp cấu hình theo **F1 trung bình test cao nhất trong từng cách đặt ngưỡng**; nếu hòa, ưu tiên Recall attack trung bình cao hơn, rồi tên model/cấu hình theo thứ tự cố định.
- FPR thực tế được báo trực tiếp; không áp dụng tỷ số Recall/FPR hoặc điều kiện loại cứng.
- Không gộp test các vòng thành OOF duy nhất: account và sample có thể lặp giữa các vòng.
- **Lý do chọn đánh giá này:** benign có thể khác nhau giữa account. Giữ ngoài toàn bộ account ở val/test giúp quan sát rủi ro tổng quát hóa và FPR trên account chưa thấy; trung bình và độ lệch chuẩn cho thấy mức độ ổn định.
- Kết quả năm vòng phục vụ lựa chọn cấu hình/ngưỡng, **không phải test cuối độc lập**. Tỷ lệ attack giữa các phần có thể khác nhau; dữ liệu cũng đã xuất hiện trong các khảo sát trước.

**Kết quả RF simple** — đứng đầu F1 trung bình ở cả hai cách đặt ngưỡng:

| Cách đặt ngưỡng | ACC (%) | F1 | FPR test (%) | Recall attack (%) |
| --- | ---: | ---: | ---: | ---: |
| Max F1 trên val | 97,88 ± 1,24 | 0,8382 ± 0,0882 | 1,40 ± 1,32 | 87,03 ± 10,28 |
| FPR 0,5% trên train | 98,00 ± 1,27 | 0,8407 ± 0,0957 | 1,09 ± 1,27 | 83,90 ± 7,89 |

Đã chạy, lưu và kiểm tra đủ **45 model** trong [training.ipynb](training/training.ipynb). [Manifest model](training/artifacts/models/manifest.json), [kết quả max F1 val](training/artifacts/evaluation/val_max_f1/summary.csv), [kết quả FPR train](training/artifacts/evaluation/train_quantile/summary.csv).

**Đã chọn: RF simple 300 cây, `max_depth=8`, `min_samples_leaf=5`, đặt ngưỡng bằng quantile 0,995 trên benign train.** Chia theo account kiểm tra khả năng nhận diện trên account chưa thấy, khi cấu trúc mẫu benign có thể thay đổi. Trong 9 cấu hình dùng cùng cách đặt ngưỡng quantile train, RF simple có FPR trung bình và độ lệch chuẩn FPR thấp nhất, đồng thời giữ Recall attack **83,90%** và F1 **0,8407**. So với RF simple dùng max F1 val, FPR giảm từ **1,40% xuống 1,09%**, đổi lại Recall giảm từ **87,03% xuống 83,90%**. Chọn đánh đổi này để hạn chế cảnh báo nhầm mà vẫn nhận diện attack khá tốt.

FPR test là **1,09% ± 1,27 điểm phần trăm**, nên chưa bảo đảm FPR 0,5% trên account mới. Ngưỡng được tính riêng từ benign train của từng model. Các bảng vẫn xếp theo F1; quyết định lựa chọn cuối cân nhắc thêm FPR và Recall. Notebook giữ hai cách đặt ngưỡng chính và phần SHAP; cell cuối trình bày kết quả, lý do lựa chọn.

### Refit model dùng cho pipeline

**Đã thực hiện:** Cell cuối `training/training.ipynb` fit lại RF simple 300 cây, `max_depth=8`, `min_samples_leaf=5`, `class_weight=balanced`, seed 42 trên toàn bộ **15.368 mẫu** (14.722 benign, 646 attack). Học lại preprocessing và mean/median từ full train; ngưỡng lấy quantile 0,995 của score benign full train, hiện là **0,62164102278**. FPR trên benign train là **0,5026%**, không phải FPR trên account mới.

Checkpoint ở [training/checkpoint_4_pipeline/](training/checkpoint_4_pipeline/): model, preprocessing, numeric defaults, config, manifest và train scores để tính lại ngưỡng. Pipeline nạp bundle này; các metric đánh giá vẫn dùng 5 lần chia account đã lưu, không đánh giá chất lượng bằng chính dữ liệu dùng refit.

## Build pipeline

### Xử lý lỗi theo feature khi inference

Áp dụng trong [FeatureBuilder](pipeline/src/features.py), tái dùng [utils/filter.py](utils/filter.py). Thiếu hẳn cột đầu vào được xử lý như thiếu giá trị. Mean/median và mã permission lấy từ artifact đi cùng model, không tính lại trên stream. Giá trị số đọc được và hữu hạn được giữ nguyên; hiện chưa kiểm tra hoặc cắt theo khoảng giá trị nghiệp vụ.

| Cột gốc / feature đầu ra | Trường hợp thiếu hoặc lỗi | Xử lý trong pipeline |
| --- | --- | --- |
| `event_ts` → `day_of_week` | Trống hoặc không parse được timestamp | Đặt **0**; timestamp hợp lệ thì lấy thứ theo UTC, thứ Hai = 0. Fallback trùng mã thứ Hai, không thêm cờ missing. |
| `event_ts` → `quarter_of_year` | Trống hoặc không parse được timestamp | Đặt **0**; timestamp hợp lệ thì lấy quý 1–4 theo UTC. |
| `sensor_payload` → 32 feature | JSON tổng thể hỏng, sensor vắng, thiếu/lặp trường hoặc giá trị không phải số hữu hạn | Parse độc lập 8 sensor `accel`, `baro`, `grav`, `gyro`, `light`, `mag`, `prox`, `rot`. Đọc đủ `mean`, `var`, `n` thì `has_<sensor> = 1` và giữ ba giá trị. Nếu không đủ thì cờ và cả ba thống kê của sensor đó bằng **0**. Sensor đọc được vẫn giữ dù sensor khác hoặc JSON tổng thể bị lỗi; không thêm cờ lỗi riêng. |
| `granted_permissions` → 10 cờ `has_<permission>` và `permission_code_sum` | Trống, quyền lặp, khác chữ hoa/thường hoặc quyền mới chưa có mã | Chuẩn hóa chữ thường, bỏ khoảng trắng, tách chuỗi bằng `;` hoặc đọc danh sách quyền; mỗi quyền chỉ tính một lần. Giữ quyền đã biết, bỏ qua quyền ngoài schema. Không còn quyền hợp lệ thì cả 10 cờ và tổng mã bằng **0**; tổng mã dùng bảng đã lưu. |
| `client_ua` → `ver_idx_0`, `ver_idx_1`, `ver_idx_2` | Thiếu hoặc không khớp cấu trúc số `major.minor.patch` | Cả ba feature bằng **0** nếu không tách được; khớp thì giữ ba thành phần số. Không suy phiên bản từ OS/kênh bản dựng. |
| `sensor_consistency`, `missing_sensor_consist` | Thiếu, không chuyển được sang số, `NaN` hoặc vô hạn | Dùng **median = 0,845** đã lưu và đặt `missing_sensor_consist = 1`. Giá trị hợp lệ, kể cả 0, giữ nguyên và cờ = **0**. |
| `battery_level` | Thiếu, không chuyển được sang số, `NaN` hoặc vô hạn | Dùng **median = 0,582** đã lưu. |
| `handshake_ms` | Thiếu, `N/A`, không chuyển được sang số hoặc vô hạn | Dùng **median = 60,12** đã lưu. |
| `retry_count` | Thiếu, `-`, không chuyển được sang số hoặc vô hạn | Dùng **median = 1** đã lưu. |
| `session_duration_s` | Thiếu, không chuyển được sang số hoặc vô hạn | Dùng **median = 222,75** đã lưu. |
| `scan_duration_ms` | Thiếu, không chuyển được sang số hoặc vô hạn | Dùng **median = 445,37** đã lưu. |
| `visible_network_count` | Thiếu, không chuyển được sang số hoặc vô hạn | Dùng **mean = 7,4746225924** đã lưu. |
| `storage_free_ratio` | Thiếu, không chuyển được sang số hoặc vô hạn | Dùng **mean = 0,41963437012** đã lưu. |
| `ram_used_ratio` | Thiếu, không chuyển được sang số hoặc vô hạn | Dùng **mean = 0,620828279542** đã lưu. |
| `process_count` | Thiếu, không chuyển được sang số hoặc vô hạn | Dùng **mean = 117,447293077** đã lưu. |
| `step_ratio` | Thiếu, không chuyển được sang số hoặc vô hạn | Dùng **median = 0,00027** đã lưu. |
| `hour_of_day` | Thiếu, không chuyển được sang số hoặc vô hạn | Giữ **giá trị cố định = 0**; không tự suy lại từ `event_ts`. |
| `noise_a` | Thiếu, không chuyển được sang số hoặc vô hạn | Dùng **mean = 0,242804984383** đã lưu. |
| `noise_b` | Thiếu, không chuyển được sang số hoặc vô hạn | Dùng **mean = 49,8286387298** đã lưu. |
| `noise_c` | Thiếu, không chuyển được sang số hoặc vô hạn | Dùng **mean = 0,0196991150442** đã lưu. |
| `connection_type` | Thiếu hoặc tên danh mục không nhận diện được sau khi chuẩn hóa | Đặt mã **0** (`wifi`). Danh mục `unknown` đã biết vẫn giữ mã **3**; giữ dtype categorical. |
| `os_family` | Thiếu hoặc tên danh mục không nhận diện được sau khi chuẩn hóa | Đặt mã **0** (`os_a`); giữ dtype categorical. |
| `app_build_channel` | Thiếu hoặc tên danh mục không nhận diện được sau khi chuẩn hóa | Đặt mã **0** (`stable`); giữ dtype categorical. |
| `session_id` — metadata | Thiếu, chuỗi trống hoặc không phải chuỗi | Ghi vào `errors.jsonl`, không chấm điểm bản ghi đó. Không tạo ID giả hoặc risk score bằng 0. |
| `account_id`, `label` — không thuộc feature | Thiếu hoặc có trong bản ghi đầu vào | Không dùng để tạo feature/chấm điểm; không cần fill. Stream không cần nhãn. |

Sau bước này, model nhận đúng **67 feature**, không có giá trị thiếu/vô hạn. Worker bọc `try/except` cho từng flow: lỗi trích xuất hoặc dự đoán không phục hồi được thì lưu bản ghi gốc và nguyên nhân vào `errors.jsonl`, sau đó tiếp tục flow sau. Không thêm feature hoặc cờ missing mới vào RF.

Transform đồng thời trả metadata **`data_missing`**: danh sách tên feature không đọc được hoặc thiếu và đã phải dùng default, xác định từ dữ liệu trước khi fill. Ví dụ `handshake_ms` lỗi thì ghi `handshake_ms`; `event_ts` lỗi thì ghi `day_of_week`, `quarter_of_year`; version lỗi thì ghi ba feature version. Giá trị 0 hợp lệ không được coi là missing. Sensor vắng bình thường đã có `has_sensor`; phân biệt với sensor có mặt nhưng đọc lỗi để tránh coi mọi sensor vắng là lỗi dữ liệu. Metadata này đi vào output, không thuộc 67 feature đầu vào model.

**Nguồn default:** toàn bộ **15.368 dòng sessions_train.csv**, khớp model RF refit full-data. Giữ các lựa chọn mean/median theo từng feature đã chốt; giờ/ngày/quý, sensor, permission, version và categorical giữ quy tắc riêng. Giá trị mean trong bảng làm tròn 12 chữ số có nghĩa; pipeline dùng đầy đủ độ chính xác trong [numeric_defaults.json](training/checkpoint_4_pipeline/numeric_defaults.json). Không làm tròn default cột đếm thành số nguyên. Preprocessing, defaults và ngưỡng đều được học lại khi refit full train; kết quả đánh giá 5 lần chia không thay đổi.


### Kiến trúc và kiểm thử hiện tại

Một producer đọc từng session → queue giới hạn mặc định 1.024 → một worker giữ RF và xử lý ngay từng flow. Không gom batch. Code nằm trong `pipeline/src/`; regression/fault tests và clock ảo nằm trong `pipeline/test/`. Dùng duy nhất requirements.txt ở gốc.

Cơ sở lựa chọn: stream có gap trung bình khoảng 19,5 phút, nhỏ nhất 59,573 ms; RF riêng đã đo 51,88 ms/flow. Queue xử lý những flow đến khi worker bận, không bảo đảm không bao giờ tràn.

| Thành phần | Lý do sử dụng |
| --- | --- |
| Python 3.12, csv/json | Đọc tăng dần CSV/JSONL, giữ raw flow lỗi và vị trí nguồn; cùng hệ sinh thái model. |
| threading + queue.Queue | Producer độc lập với worker, giới hạn dữ liệu chờ, RF nạp một lần. |
| Pandas/NumPy + extractor train | Đúng 67 feature, dtype/schema/default đã lưu; không fit stream. |
| Model factory + SHA-256 | Input đầy đủ feature → score [0,1]; thay backend qua config, kiểm đúng bộ artifact. |
| JSONL + fsync + checkpoint | Ghi trước xác nhận, prefix không vượt flow chưa xong, lưu các khoảng hoàn tất khác thứ tự và rollback tail khi resume. |
| Clock ảo | Full stream gần 60 ngày, RF/transform/sink chạy thật; chỉ bỏ thời gian nhàn rỗi trên timeline. Không biến file thành burst. |
| unittest + CSV timing | Kiểm tra parity, missing, lỗi, overflow/nhận lại flow và resume; đo từng bước, queue và latency toàn flow. |

Queue đầy: chỉ flow mới bị từ chối lưu raw với `type_error=queue_full` và cảnh báo; worker/queue cũ tiếp tục, flow sau thử enqueue bình thường. Lỗi parse/transform/predict ghi `Can_not_detect`, score/prediction null và tiếp tục. Lỗi nguồn/đĩa/checkpoint là lỗi vận hành, báo thất bại, không xác nhận đã lưu.

RF simple 300 cây refit full train và threshold **0,6216410227796889** trong `training/checkpoint_4_pipeline/` không thay đổi khi build pipeline. Model mới chỉ cần adapter đúng 67 feature → score [0,1].

Clock ảo bao phủ 4.430/4.430 flow, 0 lỗi, không thiếu/trùng; 219 cảnh báo không phải FPR vì stream chưa có nhãn. Queue peak 1/1.024; tổng lệnh 361,96 s, service mean 81,19 ms/flow, end-to-end P95 138,58 ms trên máy phát triển. Timestamp thiếu phát tại lịch trước, giữ raw thiếu; timestamp đi lùi clamp lịch và đếm riêng. Mô phỏng này không chứng minh scheduling OS hoặc bảo đảm tải production.

Output được tạo trong `evaluation/output_clock_ao/`: scores/errors JSONL, checkpoint, timing từng flow, summary, audit và RESULT.md. `evaluation/test_report.json` lưu các ca kiểm tra; `evaluation/RESULT.md` tổng hợp kết quả. Các file runtime không push vào Git.

Một process ghi mỗi bộ output, source không thay đổi khi resume. Queue RAM chưa phải durable ingress. 100× tải cần đo burst/disk/capacity; production cần durable source, worker/partition phù hợp, monitoring, retention, version/rollback và theo dõi drift.

### HTTP replay và Docker Compose

Đã chốt và triển khai thêm hai process/container độc lập: **replay** đọc CSV, lên lịch và gửi HTTP; **inference** nạp RF một lần, nhận vào queue giới hạn, worker tạo feature/chấm điểm/ghi output. Clock ảo toàn file giữ nguyên. Tách nguồn khỏi inference giúp thử flow đến khi RF bận và kiểm tra giao tiếp/retry, không tự làm RF nhanh hơn.

| Thành phần / công nghệ | Lý do và giới hạn |
| --- | --- |
| HTTP chuẩn Python (`http.server`, `urllib`) | Ít dependency cho demo, request nhanh chỉ enqueue, không chờ RF. Không coi server demo là gateway production. |
| `GET /health`, `GET /status` | Replay đợi model sẵn sàng; kiểm số flow nhận/commit và lỗi worker. |
| `POST /sessions`, `POST /finish` | Envelope gồm run_id, sequence 1..N, raw_flow. Chỉ kết thúc input khi đủ sequence; worker tiếp tục đến khi lưu đủ kết quả. |
| Retry hữu hạn + dedup theo run/sequence/payload | Mất response không enqueue/chấm/lưu lỗi trùng trong cùng run; xung đột payload trả 400. HTTP 202 chỉ là nhận RAM hoặc lưu queue_full, không cam kết score/durable ingress qua crash. |
| Dockerfile + `docker.yml` | Một image có code/model/dependency, hai container dùng lệnh khác nhau, Compose healthcheck và mạng nội bộ; chung volume output. Tests/clock là tool chạy riêng, không tạo thêm container trong demo mặc định. |
| JSONL/checkpoint hiện có | Queue đầy chỉ raw flow bị từ chối lưu queue_full và cảnh báo; flow sau vẫn nhận lại. Parse/model lỗi thành Can_not_detect. Checkpoint HTTP đối chiếu run, chưa khôi phục queue HTTP qua crash; resume file nguồn vẫn giữ. |

**Đoạn demo:** 100 dòng gốc liên tiếp **1.264–1.363**, có span ngắn nhất với đủ 100 dòng nhưng vẫn dài **78.734,282 giây**. Giữ nguyên raw/timestamp/thứ tự, chỉ cap gap lịch phát ở **0,1 giây**, tạo lịch 9,9 giây; gap nhỏ hơn cap vẫn giữ. Đây là demo nén thời gian, không gọi là replay đúng nhịp gốc. `--gap-cap-seconds 0` giữ gap thật và có thể chạy hàng giờ; `--count` đổi số flow. `selection.json` ghi cả lịch/span gốc và demo, số gap bị cap, SHA-256 nguồn.

**Output:** `evaluation/output_replay/` gồm score/errors, timing, checkpoint, summary/audit/RESULT.md, segment gốc, selection, emissions và client/server summaries. Inference là writer duy nhất của score/timing; sender ghi selection và báo cáo cuối sau khi server complete. Latency server từ admission đến output, tách sender emission lag/HTTP ACK; không so đồng hồ monotonic giữa container. Thời gian client không bao gồm build image hay toàn bộ quá trình khởi động Compose; model load được báo riêng.

**Kết quả:** 34 regression/fault tests; HTTP thật giữa hai process Windows với 100/100 score, 0 lỗi, audit pass và score khớp clock ảo trong sai số số thực. Lượt đo khoảng 12,9 s có chờ local server, service mean khoảng 69,12 ms/flow, server P95 khoảng 80,12 ms.

## Makefile

| Target | Chức năng |
| --- | --- |
| `make install`, `make test` | Cài requirements và chạy regression/fault tests. |
| `make clock` / `make run` | Full clock ảo. |
| `make replay` | HTTP demo với hai process local, mặc định 100 flow và gap cap 0,1 s. |
| `make evaluate` | Tests + clock + HTTP demo. |
| `make reproduce` | Tests/demo ở bản export tối thiểu bằng interpreter hiện có. |
| `make serve` / `make resume` | Full nguồn theo timestamp thật và resume file checkpoint. |
| `make docker-build`, `make docker-test`, `make docker-clock` | Build image và chạy các tool riêng bằng Compose. |
| `make docker-run`, `make docker-down` | Hai container inference/replay, kết thúc theo exit code replay; dọn container/network, giữ output host. |

Tham số `PYTHON`, `OUTPUT_ROOT`, `QUEUE_SIZE`, `REPLAY_COUNT`, `GAP_CAP_SECONDS`; các biến queue/count/cap được export cho Compose. Chạy từ gốc repository. [README.md](README.md) là hướng dẫn tổng, gồm prerequisite, exact commands, output, model và giới hạn vận hành.
