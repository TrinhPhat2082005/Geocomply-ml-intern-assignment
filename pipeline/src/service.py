"""One session per call; exceptions are isolated to that session."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timezone
from pathlib import Path
import time

from .config import Settings, load_settings
from .features import FeatureBuilder
from .model import ModelModule


class ScoringService:
    def __init__(self, settings: Settings, features: FeatureBuilder, model: ModelModule):
        self.settings, self.features, self.model = settings, features, model

    @classmethod
    def load(cls, config: str | Path) -> 'ScoringService':
        settings = load_settings(config)
        return cls(settings, FeatureBuilder(settings.preprocessing_path, settings.numeric_defaults_path),
                   ModelModule.load(settings))

    @staticmethod
    def error(record, error: Exception | str, *, stage='source', type_error='Can_not_detect',
              data_missing=None) -> dict:
        session_id = record.get('session_id') if isinstance(record, Mapping) else None
        return {'status': 'error', 'session_id': session_id if isinstance(session_id, str) else None,
                'risk_score': None, 'prediction': None, 'data_missing': data_missing,
                'type_error': type_error, 'stage': stage, 'error': str(error)[:1000],
                'error_type': type(error).__name__ if isinstance(error, Exception) else 'InvalidRecord',
                'raw_flow': record, 'recorded_at': datetime.now(timezone.utc).isoformat()}

    def score_one(self, record) -> tuple[dict, dict]:
        timings = {'transform_ms': 0.0, 'inference_ms': 0.0}
        stage, missing = 'validation', None
        started = time.perf_counter()
        try:
            if not isinstance(record, Mapping) or not isinstance(record.get('session_id'), str) or not record['session_id'].strip():
                raise ValueError('Missing or invalid session_id')
            stage = 'transform'
            features, missing = self.features.transform_one(record)
            timings['transform_ms'] = (time.perf_counter() - started) * 1000
            stage, started = 'inference', time.perf_counter()
            score = float(self.model.predict(features)[0])
            timings['inference_ms'] = (time.perf_counter() - started) * 1000
            return {'status': 'ok', 'session_id': record['session_id'], 'risk_score': score,
                    'prediction': int(score >= self.settings.threshold), 'data_missing': missing,
                    'threshold': self.settings.threshold, 'model_version': self.settings.model_version}, timings
        except Exception as error:
            if stage == 'transform':
                timings['transform_ms'] = (time.perf_counter() - started) * 1000
            elif stage == 'inference':
                timings['inference_ms'] = (time.perf_counter() - started) * 1000
            return self.error(record, error, stage=stage, data_missing=missing), timings

    def score_records(self, records: list) -> list[dict]:
        """Compatibility helper; deliberately no micro-batching."""
        return [self.score_one(record)[0] for record in records]
