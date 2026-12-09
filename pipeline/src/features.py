"""Inference-only missing-value handling around the train-fitted extractor."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import hashlib
import json
import math
import re
from pathlib import Path

import numpy as np
import pandas as pd

from utils.filter import (CATEGORY_MAPS, CATEGORICAL_COLUMNS, FEATURE_COLUMNS,
                         NUMERIC_SOURCE_COLUMNS, REQUIRED_COLUMNS, SENSORS,
                         PERMISSION_FEATURES, VERSION_FEATURES, SessionFeatureExtractor)


def _scalar(value):
    if value is None or value is pd.NA:
        return ''
    if isinstance(value, (str, int, float, bool, np.number)):
        return value
    return ''


class FeatureBuilder:
    """Raw sessions -> 67 features with train-fitted numeric defaults; no runtime fit."""

    def __init__(self, preprocessing_path: str | Path, numeric_defaults_path: str | Path):
        self.extractor = SessionFeatureExtractor.load(preprocessing_path)
        state = json.loads(Path(numeric_defaults_path).read_text(encoding='utf-8'))
        preprocessing_hash = hashlib.sha256(Path(preprocessing_path).read_bytes()).hexdigest()
        if (state.get('schema_version') != 1 or state.get('status') != 'accepted'
                or state.get('preprocessing_sha256') != preprocessing_hash
                or state.get('fit_rows') != self.extractor.fit_rows_):
            raise ValueError('Numeric defaults do not match the fitted preprocessing')
        rules = state.get('defaults', {})
        if set(rules) != set(NUMERIC_SOURCE_COLUMNS):
            raise ValueError('Numeric defaults must cover exactly the 15 numeric source columns')
        self.numeric_defaults = {}
        for column, rule in rules.items():
            value = float(rule['value'])
            if rule.get('method') not in {'mean', 'median', 'fixed_0'} or not math.isfinite(value):
                raise ValueError(f'Invalid numeric default: {column}')
            if rule['method'] == 'fixed_0' and value != 0:
                raise ValueError(f'Invalid fixed-zero default: {column}')
            self.numeric_defaults[column] = value
        for column, median in self.extractor.medians_.items():
            if rules[column]['method'] != 'median' or self.numeric_defaults[column] != median:
                raise ValueError(f'Numeric default differs from saved median: {column}')
        self.extractor.retry_fallback = self.numeric_defaults['retry_count']

    def transform(self, records: Sequence[Mapping]) -> pd.DataFrame:
        if not records:
            empty = pd.DataFrame(columns=list(FEATURE_COLUMNS), dtype='float64')
            for column, mapping in CATEGORY_MAPS.items():
                empty[column] = pd.Categorical([], categories=list(mapping.values()))
            return empty
        rows = []
        for record in records:
            if not isinstance(record, Mapping):
                raise TypeError('Each session must be a JSON object/mapping')
            row = {column: _scalar(record.get(column)) for column in REQUIRED_COLUMNS}
            if isinstance(record.get('sensor_payload'), Mapping):
                row['sensor_payload'] = record['sensor_payload']
            permissions = record.get('granted_permissions')
            if isinstance(permissions, (list, tuple, set)):
                tokens = [str(p).strip().lower() for p in permissions if isinstance(p, str)]
            else:
                tokens = str(row['granted_permissions']).lower().split(';')
            # Preserve known permissions; new permission names have no trained feature/code.
            row['granted_permissions'] = ';'.join(sorted({p.strip() for p in tokens}
                .intersection(self.extractor.permission_codes_)))
            for column in CATEGORICAL_COLUMNS:
                row[column] = str(row[column]).strip().lower()
            rows.append(row)
        frame = pd.DataFrame(rows)
        for column in NUMERIC_SOURCE_COLUMNS:
            # Leave the two median fields untouched so the existing missing flag
            # is computed from the original sensor_consistency before filling.
            if column not in self.extractor.medians_:
                values = pd.to_numeric(frame[column], errors='coerce').replace([np.inf, -np.inf], np.nan)
                frame[column] = values.fillna(self.numeric_defaults[column])
        features = self.extractor.transform(frame, inference=True)
        for column in CATEGORICAL_COLUMNS:
            # 0 is already a valid category in the train-fitted schema.
            features[column] = features[column].fillna(0)
        numeric = [c for c in FEATURE_COLUMNS if c not in CATEGORICAL_COLUMNS]
        features[numeric] = features[numeric].apply(pd.to_numeric, errors='coerce').replace(
            [np.inf, -np.inf], np.nan).fillna(0)
        if features.isna().any().any() or not np.isfinite(features.to_numpy(dtype='float64')).all():
            raise ValueError('Feature extraction did not produce finite full features')
        return features.loc[:, list(FEATURE_COLUMNS)]

    def transform_one(self, record: Mapping) -> tuple[pd.DataFrame, list[str]]:
        """Existing features plus fallback provenance, never extra model inputs."""
        missing = set()
        for column in NUMERIC_SOURCE_COLUMNS:
            try:
                valid = math.isfinite(float(record.get(column)))
            except (TypeError, ValueError, OverflowError):
                valid = False
            if not valid:
                missing.add(column)
        if pd.isna(pd.to_datetime(_scalar(record.get('event_ts')), utc=True,
                                 format='ISO8601', errors='coerce')):
            missing.update(('day_of_week', 'quarter_of_year'))
        if not re.search(r'(?<![\d.])(\d+)\.(\d+)\.(\d+)(?![\d.])',
                         str(_scalar(record.get('client_ua')))):
            missing.update(VERSION_FEATURES)
        for column, mapping in CATEGORY_MAPS.items():
            if str(_scalar(record.get(column))).strip().lower() not in mapping:
                missing.add(column)
        permissions = record.get('granted_permissions')
        if permissions is None or not isinstance(permissions, (str, list, tuple, set)):
            missing.update((*PERMISSION_FEATURES, 'permission_code_sum'))
        frame = self.transform([record])
        payload = record.get('sensor_payload')
        text = json.dumps(payload) if isinstance(payload, Mapping) else str(_scalar(payload))
        # A sensor's absence is normal. Report a named but unreadable sensor.
        for sensor in SENSORS:
            if re.search(r'"' + re.escape(sensor) + r'"\s*:', text) and not frame.iloc[0][f'has_{sensor}']:
                missing.update(f'{sensor}_{field}' for field in ('mean', 'var', 'n'))
        return frame, [column for column in FEATURE_COLUMNS if column in missing]
