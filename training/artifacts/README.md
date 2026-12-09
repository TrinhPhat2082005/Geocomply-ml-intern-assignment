# Artifact theo thành phần

Các artifact dùng cùng protocol trong `training/evaluation_protocol.json`: 5 lần chia theo account gần 8:1:1, 9 cấu hình mỗi vòng. Đường dẫn dưới đây tính từ `training/artifacts/`.

| Thư mục | Nội dung | Nơi tạo/đọc chính |
| --- | --- | --- |
| `models/fold_1..5/` | 45 model: RF/LightGBM joblib, XGBoost UBJSON | `training.ipynb`, SHAP |
| `models/manifest.json` | Schema, cấu hình, hash model, đường dẫn preprocessing/score và hai ngưỡng | Notebook, các hàm kiểm tra/khảo sát |
| `preprocessing/fold_1..5/` | Một `preprocessing.json` mỗi vòng: median, bảng mã permission, schema | Notebook, t-SNE, SHAP |
| `scores/fold_1..5/` | `train_scores.npz`, `validation_scores.npz` của 9 cấu hình | So sánh ngưỡng, kiểm tra kết quả |
| `evaluation/val_max_f1/` | Dự đoán test, metric từng vòng, tổng hợp và cấu hình đứng đầu theo max F1 val | `training.ipynb` |
| `evaluation/train_quantile/` | Kết quả quantile 0,995 benign train và bảng so sánh hai cách đặt ngưỡng | `training.ipynb` |
| `splits/` | Thống kê account, tỷ lệ các phần, membership từng dòng và độ bao phủ account | Notebook, kiểm tra artifact |
| `analysis/accounts/` | Báo cáo số benign/attack theo account | Khảo sát dữ liệu |
| `analysis/tsne/` | Tọa độ, mẫu, thống kê và biểu đồ t-SNE | Cell đầu `data_exploration.ipynb` |
| `analysis/feature_defaults/` | Range/skew của cột số và bảng mean/median từ train fold 1 | Cell cuối `data_exploration.ipynb`; bản đã chốt nằm trong `training/checkpoint_4_pipeline/numeric_defaults.json` |
| `analysis/shap/` | Giá trị SHAP, bảng importance và biểu đồ | `shap_analysis.py`, `training.ipynb` |
| `trials/threshold_safety/` | Kết quả thử ngưỡng an toàn trước đây | Chỉ lưu lịch sử; code trial đã bỏ, notebook chính không sử dụng |
| `trials/xgb_500/` | 5 model XGBoost 500 cây và kết quả thử trước đây | Chỉ lưu lịch sử; code trial đã bỏ, notebook chính không sử dụng |
| `metadata/` | Policy của lượt chạy, phiên bản thư viện, báo cáo kiểm tra, lịch sử dọn/chuyển file | Kiểm tra và truy vết |

**Cách quản lý**

- Tên `fold_N` phải khớp giữa model, preprocessing và score. Không ghép model với median hoặc bảng mã từ vòng khác.
- Các đường dẫn trong `models/manifest.json` tính từ thư mục `models/`: `model_file` nằm trong `fold_N/`; `preprocessing_file` và `train_scores_file` trỏ sang `../preprocessing/` và `../scores/`.
- Test score nằm trong `evaluation/val_max_f1/evaluation_predictions.csv`. Hai cách đặt ngưỡng dùng cùng model và cùng test score.
- CSV đầu vào đã chia nằm ở `data/splited/`; membership account gốc vẫn ở `data/splits/account_repeated_811_v3.csv`. Việc tổ chức artifact không đổi dữ liệu hoặc cách chia.
- Bundle RF refit full train nằm ở **`training/checkpoint_4_pipeline/`**: model, preprocessing, defaults, config, manifest, train scores và verification. Báo cáo stream ở `pipeline/artifacts/validation.json`. Docker copy checkpoint này, không mang toàn bộ artifact CV. Chỉ có một `requirements.txt` ở thư mục gốc.
- `metadata/cleanup_manifest.json` là lịch sử dọn file trước đây; `metadata/reorganization.json` ghi ánh xạ đường dẫn cũ–mới và hash khi tổ chức lại. Các đường dẫn lịch sử trong hai file này không phải đường dẫn để nạp model hiện tại.

**Chạy và kiểm tra:** xem [README tổng](../../README.md). `python training/verify_artifacts.py` kiểm tra artifact training; `make test` kiểm tra pipeline và feature extractor. Chỉ dùng `--resume` khi đã có checkpoint tương ứng.

Test của feature extractor nằm trong [`training/tests/`](../tests/), chạy riêng bằng `python -m unittest discover -s training/tests -p "test_*.py" -v` từ gốc repo. Test pipeline/HTTP nằm trong `pipeline/test/`.

Các thay đổi bố cục chỉ cập nhật đường dẫn; không train lại model hoặc tính lại feature/score đã lưu.
