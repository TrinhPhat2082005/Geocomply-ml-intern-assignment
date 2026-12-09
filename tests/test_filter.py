"""Behavioral checks for extraction, inference policies, and fitted state."""

import csv
import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

from utils.filter import (
    CATEGORY_MAPS, CATEGORICAL_COLUMNS, FEATURE_COLUMNS,
    SessionFeatureExtractor, parse_sensor_payload,
)

ROOT = Path(__file__).resolve().parents[1]


def training_rows():
    with (ROOT / "data" / "sessions_train.csv").open(encoding="utf-8", newline="") as source:
        sample = next(csv.DictReader(source))
    frame = pd.DataFrame([sample.copy() for _ in range(4)])
    frame["label"] = [0, 0, 1, 1]
    frame["sensor_consistency"] = [0.9, np.nan, 0.1, 0.3]
    frame["battery_level"] = [0.2, 0.8, np.nan, 0.4]
    frame["granted_permissions"] = ["camera", "accounts", "camera;accounts", "sms"]
    return frame


class FeatureExtractionTests(unittest.TestCase):
    def test_sensor_parsers_do_not_borrow_fields_from_next_sensor(self):
        payload = '{"gyro":{"mean":-1,"var":0},"accel":{"n":2e1,"var":0.4,"mean":-0.5}}'
        values = parse_sensor_payload(payload)
        self.assertEqual(values["has_gyro"], 0)
        self.assertEqual(values["gyro_n"], 0)
        self.assertEqual(values["has_accel"], 1)
        self.assertEqual(values["accel_n"], 20)
        self.assertEqual(values["accel_mean"], -0.5)
        self.assertEqual(len(values), 32)

    def test_truncated_json_preserves_complete_sensor_statistics(self):
        with (ROOT / "data" / "stream_sessions.csv").open(encoding="utf-8", newline="") as source:
            selected = {r["session_id"]: r for r in csv.DictReader(source)
                        if r["session_id"] in {"h_003290", "h_000748"}}
        first = parse_sensor_payload(selected["h_003290"]["sensor_payload"])
        second = parse_sensor_payload(selected["h_000748"]["sensor_payload"])
        self.assertEqual({s[4:] for s, v in first.items() if s.startswith("has_") and v}, {"baro", "rot"})
        self.assertEqual({s[4:] for s, v in second.items() if s.startswith("has_") and v}, {"accel", "rot"})
        self.assertEqual(second["prox_mean"], 0)

    def test_fixed_schema_medians_and_missing_flag(self):
        frame = training_rows()
        extractor = SessionFeatureExtractor().fit(frame)
        values = extractor.transform(frame)
        self.assertEqual(list(values.columns), list(FEATURE_COLUMNS))
        self.assertEqual(values.shape, (4, 67))
        self.assertNotIn("label", values)
        self.assertNotIn("account_id", values)
        self.assertEqual(extractor.medians_, {"sensor_consistency": 0.3, "battery_level": 0.4})
        self.assertEqual(values["missing_sensor_consist"].tolist(), [0, 1, 0, 0])
        for name in CATEGORICAL_COLUMNS:
            self.assertEqual(values[name].dtype.name, "category")
            self.assertEqual(values[name].cat.categories.tolist(), list(CATEGORY_MAPS[name].values()))

    def test_transform_cannot_learn_from_held_out_labels_or_values(self):
        frame = training_rows()
        extractor = SessionFeatureExtractor().fit(frame)
        medians, codes = extractor.medians_.copy(), extractor.permission_codes_.copy()
        held_out = frame.copy()
        held_out["label"] = 1 - held_out["label"]
        held_out["battery_level"] = 0.99
        extractor.transform(held_out)
        self.assertEqual(extractor.medians_, medians)
        self.assertEqual(extractor.permission_codes_, codes)

    def test_runtime_fallbacks_are_explicit_and_not_applied_to_training(self):
        frame = training_rows()
        broken = frame.iloc[[0]].copy()
        broken["event_ts"] = ""
        broken["handshake_ms"] = "N/A"
        broken["retry_count"] = "-"
        extractor = SessionFeatureExtractor(retry_fallback=-1).fit(frame)
        training_mode = extractor.transform(broken)
        self.assertTrue(training_mode[["day_of_week", "quarter_of_year", "handshake_ms", "retry_count"]].isna().all().all())
        runtime = extractor.transform(broken, inference=True)
        self.assertEqual(runtime[["day_of_week", "quarter_of_year", "handshake_ms", "retry_count"]].iloc[0].tolist(), [0, 0, 0, -1])
        with self.assertRaisesRegex(ValueError, "retry_fallback"):
            SessionFeatureExtractor().fit(frame).transform(broken, inference=True)

    def test_saved_state_reproduces_identical_features(self):
        frame = training_rows()
        extractor = SessionFeatureExtractor().fit(frame)
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            target = Path(directory) / "preprocessing.json"
            extractor.save(target)
            restored = SessionFeatureExtractor.load(target)
            pd.testing.assert_frame_equal(extractor.transform(frame), restored.transform(frame))

    def test_permission_order_duplicates_and_unknown_names(self):
        frame = training_rows()
        extractor = SessionFeatureExtractor().fit(frame)
        sums = extractor.permission_sums(["camera;accounts", "accounts;camera;camera"])
        self.assertEqual(sums[0], sums[1])
        with self.assertRaisesRegex(ValueError, "No saved code"):
            extractor.permission_sums(["not_a_known_permission"])


if __name__ == "__main__":
    unittest.main()
