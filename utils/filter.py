"""Extract the 67 model features defined in PLAN.md.

Fit only on training rows: permission ranks use labels, and medians use observed
training values. Save this fitted state and reuse it for validation/inference.
"""

from __future__ import annotations

import json
import math
import re
from collections import Counter
from pathlib import Path
from typing import Mapping

import numpy as np
import pandas as pd

SENSORS = ("accel", "baro", "grav", "gyro", "light", "mag", "prox", "rot")
PERMISSIONS = (
    "accounts", "camera", "contacts", "loc.coarse", "loc.fine", "net.state",
    "phone.state", "sms", "storage.read", "wifi.state",
)
CATEGORY_MAPS = {
    "connection_type": {"wifi": 0, "cellular": 1, "ethernet": 2, "unknown": 3},
    "os_family": {"os_a": 0, "os_b": 1, "os_c": 2},
    "app_build_channel": {"stable": 0, "beta": 1, "internal": 2},
}
CATEGORICAL_COLUMNS = tuple(CATEGORY_MAPS)
NUMERIC_SOURCE_COLUMNS = (
    "handshake_ms", "retry_count", "sensor_consistency", "session_duration_s",
    "scan_duration_ms", "visible_network_count", "battery_level",
    "storage_free_ratio", "ram_used_ratio", "process_count", "step_ratio",
    "hour_of_day", "noise_a", "noise_b", "noise_c",
)
SENSOR_FEATURES = tuple(
    name for sensor in SENSORS
    for name in (f"has_{sensor}", f"{sensor}_mean", f"{sensor}_var", f"{sensor}_n")
)
PERMISSION_FEATURES = tuple(f"has_{p.replace('.', '_')}" for p in PERMISSIONS)
VERSION_FEATURES = ("ver_idx_0", "ver_idx_1", "ver_idx_2")
FEATURE_COLUMNS = (
    "day_of_week", "quarter_of_year", *SENSOR_FEATURES,
    *PERMISSION_FEATURES, "permission_code_sum", *VERSION_FEATURES,
    "handshake_ms", "retry_count", "sensor_consistency", "missing_sensor_consist",
    "session_duration_s", "scan_duration_ms", "visible_network_count",
    "battery_level", "storage_free_ratio", "ram_used_ratio", "process_count",
    "step_ratio", "hour_of_day", *CATEGORICAL_COLUMNS,
    "noise_a", "noise_b", "noise_c",
)
REQUIRED_COLUMNS = (
    "event_ts", "sensor_payload", "granted_permissions", "client_ua",
    *NUMERIC_SOURCE_COLUMNS, *CATEGORICAL_COLUMNS,
)

# Each sensor has an independent bounded pattern. A broken root JSON does not
# discard complete sensors. Never consume fields inside the next sensor object.
_SENSOR_PATTERNS = {
    sensor: re.compile(r'"' + re.escape(sensor) + r'"\s*:\s*\{([^{}]*)')
    for sensor in SENSORS
}
_NUMBER = r'[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?'
_FIELD_PATTERN = re.compile(
    r'"(mean|var|n)"\s*:\s*(' + _NUMBER + r')\s*(?=,|$)'
)
_VERSION_PATTERN = re.compile(r'(?<![\d.])(\d+)\.(\d+)\.(\d+)(?![\d.])')


def _text(value) -> str:
    if value is None or value is pd.NA:
        return ""
    if isinstance(value, str):
        return value
    if isinstance(value, (float, np.floating)) and math.isnan(value):
        return ""
    return str(value)


def parse_permissions(value) -> set[str]:
    """One presence per permission; order and duplicates have no effect."""
    return {p.strip() for p in _text(value).split(";") if p.strip()}


def parse_sensor_payload(value) -> dict[str, float]:
    """Return all 32 sensor features, even for absent/truncated JSON."""
    payload = json.dumps(value) if isinstance(value, Mapping) else _text(value)
    result = {}
    for sensor, pattern in _SENSOR_PATTERNS.items():
        values = None
        for match in pattern.finditer(payload):
            fields = _FIELD_PATTERN.findall(match.group(1))
            # Duplicate keys are ambiguous, so do not accept that sensor block.
            if len(fields) != 3 or {key for key, _ in fields} != {"mean", "var", "n"}:
                continue
            parsed = {key: float(number) for key, number in fields}
            if all(math.isfinite(number) for number in parsed.values()):
                values = parsed
                break
        result[f"has_{sensor}"] = int(values is not None)
        for field in ("mean", "var", "n"):
            result[f"{sensor}_{field}"] = values[field] if values is not None else 0.0
    return result


def _require_columns(frame: pd.DataFrame) -> None:
    missing = set(REQUIRED_COLUMNS).difference(frame.columns)
    if missing:
        raise ValueError(f"Missing input columns: {sorted(missing)}")


class SessionFeatureExtractor:
    """Train-fitted feature extraction without scaling.

    ``transform(..., inference=False)`` fills only the two median-based fields.
    ``inference=True`` additionally applies the agreed date/handshake fallbacks.
    A retry fallback remains configurable because its value is not finalized.
    Unknown category names remain NaN; unknown permissions raise an explicit error.
    """

    def __init__(self, retry_fallback: float | None = None):
        if retry_fallback is not None and not math.isfinite(retry_fallback):
            raise ValueError("retry_fallback must be finite or None")
        self.retry_fallback = retry_fallback

    def fit(self, frame: pd.DataFrame, y=None) -> "SessionFeatureExtractor":
        _require_columns(frame)
        if y is None:
            if "label" not in frame:
                raise ValueError("Provide y or a label column when fitting")
            y = frame["label"]
        labels = pd.to_numeric(pd.Series(np.asarray(y)), errors="coerce")
        if len(labels) != len(frame) or not labels.isin([0, 1]).all():
            raise ValueError("y must contain one binary label per input row")
        totals = labels.value_counts()
        if not {0, 1}.issubset(totals.index):
            raise ValueError("Both classes are required to fit permission ranks")

        self.medians_ = {}
        for column in ("sensor_consistency", "battery_level"):
            values = pd.to_numeric(frame[column], errors="coerce").replace([np.inf, -np.inf], np.nan)
            median = values.median()
            if pd.isna(median):
                raise ValueError(f"Cannot learn median: {column} has no valid numbers")
            self.medians_[column] = float(median)

        counts = {0: Counter(), 1: Counter()}
        for value, label in zip(frame["granted_permissions"], labels):
            permissions = parse_permissions(value)
            unknown = permissions.difference(PERMISSIONS)
            if unknown:
                raise ValueError(f"Permissions outside the fixed schema: {sorted(unknown)}")
            counts[int(label)].update(permissions)
        ratios = {}
        for permission in PERMISSIONS:
            positive = counts[1][permission] / totals[1]
            negative = counts[0][permission] / totals[0]
            ratios[permission] = positive / negative if negative else (math.inf if positive else 0.0)
        ordered = sorted(PERMISSIONS, key=lambda p: (ratios[p], p))
        self.permission_codes_ = {p: i + 1 for i, p in enumerate(ordered)}
        self.fit_rows_ = len(frame)
        return self

    def _check_fitted(self) -> None:
        if not hasattr(self, "medians_") or not hasattr(self, "permission_codes_"):
            raise RuntimeError("Call fit() on training rows, or load() fitted state first")

    def permission_sums(self, values) -> np.ndarray:
        """Encode permission lists using this instance's fitted ranks."""
        self._check_fitted()
        sums = []
        for value in values:
            permissions = parse_permissions(value)
            unknown = permissions.difference(self.permission_codes_)
            if unknown:
                raise ValueError(f"No saved code for permissions: {sorted(unknown)}")
            sums.append(sum(self.permission_codes_[p] for p in permissions))
        return np.asarray(sums, dtype=np.int32)

    def transform(self, frame: pd.DataFrame, *, inference: bool = False) -> pd.DataFrame:
        self._check_fitted()
        _require_columns(frame)
        records = []
        for row in frame.to_dict(orient="records"):
            features = parse_sensor_payload(row["sensor_payload"])
            present = parse_permissions(row["granted_permissions"])
            features.update({f"has_{p.replace('.', '_')}": int(p in present) for p in PERMISSIONS})
            match = _VERSION_PATTERN.search(_text(row["client_ua"]))
            features.update({f"ver_idx_{i}": int(match.group(i + 1)) if match else np.nan for i in range(3)})
            records.append(features)
        result = pd.DataFrame(records, index=frame.index)
        for column in NUMERIC_SOURCE_COLUMNS:
            result[column] = pd.to_numeric(frame[column], errors="coerce").replace([np.inf, -np.inf], np.nan)
        result["missing_sensor_consist"] = result["sensor_consistency"].isna().astype("int8")
        for column, median in self.medians_.items():
            result[column] = result[column].fillna(median)
        event = pd.to_datetime(frame["event_ts"], utc=True, errors="coerce", format="ISO8601")
        result["day_of_week"] = event.dt.dayofweek.astype(float)  # Monday=0, Sunday=6
        result["quarter_of_year"] = event.dt.quarter.astype(float)
        result["permission_code_sum"] = self.permission_sums(frame["granted_permissions"])
        if inference:
            for column in ("day_of_week", "quarter_of_year", "handshake_ms"):
                result[column] = result[column].fillna(0)
            if result["retry_count"].isna().any():
                if self.retry_fallback is None:
                    raise ValueError("Set retry_fallback explicitly for missing runtime retry_count; policy is pending")
                result["retry_count"] = result["retry_count"].fillna(self.retry_fallback)
        for column, codes in CATEGORY_MAPS.items():
            result[column] = pd.Categorical(frame[column].map(codes), categories=list(codes.values()))
        return result.loc[:, list(FEATURE_COLUMNS)]

    def fit_transform(self, frame: pd.DataFrame, y=None) -> pd.DataFrame:
        """Fit and transform this training frame; keep held-out rows out of fit."""
        return self.fit(frame, y).transform(frame)

    def transform_one(self, record: Mapping, *, inference: bool = True) -> pd.DataFrame:
        return self.transform(pd.DataFrame([dict(record)]), inference=inference)

    def save(self, path: str | Path) -> None:
        self._check_fitted()
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        state = {
            "schema_version": 1, "feature_columns": list(FEATURE_COLUMNS),
            "category_maps": CATEGORY_MAPS, "medians": self.medians_,
            "permission_codes": self.permission_codes_, "fit_rows": self.fit_rows_,
            "retry_fallback": self.retry_fallback,
        }
        path.write_text(json.dumps(state, indent=2, allow_nan=False) + "\n", encoding="utf-8")

    @classmethod
    def load(cls, path: str | Path) -> "SessionFeatureExtractor":
        state = json.loads(Path(path).read_text(encoding="utf-8"))
        if state.get("schema_version") != 1 or state.get("feature_columns") != list(FEATURE_COLUMNS):
            raise ValueError("Saved feature schema does not match this extractor")
        if state.get("category_maps") != CATEGORY_MAPS:
            raise ValueError("Saved categorical mappings do not match")
        obj = cls(retry_fallback=state["retry_fallback"])
        obj.medians_ = {name: float(value) for name, value in state["medians"].items()}
        obj.permission_codes_ = {name: int(value) for name, value in state["permission_codes"].items()}
        if set(obj.medians_) != {"sensor_consistency", "battery_level"} or not all(math.isfinite(v) for v in obj.medians_.values()):
            raise ValueError("Invalid saved medians")
        if set(obj.permission_codes_) != set(PERMISSIONS) or set(obj.permission_codes_.values()) != set(range(1, 11)):
            raise ValueError("Invalid saved permission codes")
        obj.fit_rows_ = int(state["fit_rows"])
        return obj
