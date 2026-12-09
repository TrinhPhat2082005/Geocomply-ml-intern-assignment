"""The replaceable model boundary: full features -> one risk score per row.

No raw-session parsing, missing-value filling, threshold fitting or training is
performed by this module. New architectures implement RiskModel.predict_scores.
"""

from __future__ import annotations

import importlib
from pathlib import Path
from typing import Protocol

import joblib
import numpy as np
import pandas as pd

from utils.filter import CATEGORY_MAPS, FEATURE_COLUMNS
from .config import Settings


class RiskModel(Protocol):
    def predict_scores(self, features: pd.DataFrame) -> np.ndarray:
        """Receive all 67 ordered features; return shape (N,), risk scores in [0,1]."""
        ...


class ProbabilityAdapter:
    def __init__(self, estimator, positive_label=1):
        self.estimator = estimator
        classes = np.asarray(estimator.classes_)
        matches = np.flatnonzero(classes == positive_label)
        if len(matches) != 1:
            raise ValueError('Model must expose a unique positive class')
        self.positive_index = int(matches[0])

    def predict_scores(self, features: pd.DataFrame) -> np.ndarray:
        return np.asarray(self.estimator.predict_proba(features))[:, self.positive_index]


def load_sklearn(path: Path, **options) -> RiskModel:
    return ProbabilityAdapter(joblib.load(path), **options)


def load_xgboost(path: Path, **options) -> RiskModel:
    from xgboost import XGBClassifier
    estimator = XGBClassifier()
    estimator.load_model(path)
    return ProbabilityAdapter(estimator, **options)


class ModelModule:
    def __init__(self, backend: RiskModel):
        if not callable(getattr(backend, 'predict_scores', None)):
            raise TypeError('Model factory must return an object implementing predict_scores(features)')
        self.backend = backend

    @classmethod
    def load(cls, settings: Settings) -> 'ModelModule':
        module_name, factory_name = settings.model_factory.split(':', 1)
        factory = getattr(importlib.import_module(module_name), factory_name)
        return cls(factory(settings.model_path, **settings.model_options))

    def predict(self, features: pd.DataFrame) -> np.ndarray:
        if not isinstance(features, pd.DataFrame) or not features.columns.is_unique:
            raise TypeError('Model input must be a DataFrame with unique feature columns')
        if set(features.columns) != set(FEATURE_COLUMNS):
            raise ValueError('Model input must contain exactly the full 67-feature schema')
        features = features.loc[:, list(FEATURE_COLUMNS)]
        if not np.isfinite(features.to_numpy(dtype='float64')).all():
            raise ValueError('Model input contains missing/non-finite feature values')
        for column, mapping in CATEGORY_MAPS.items():
            if not features[column].isin(mapping.values()).all():
                raise ValueError(f'Invalid categorical feature code: {column}')
        if len(features) == 0:
            return np.empty(0, dtype='float64')
        scores = np.asarray(self.backend.predict_scores(features), dtype='float64')
        if scores.shape != (len(features),) or not np.isfinite(scores).all() or ((scores < 0) | (scores > 1)).any():
            raise ValueError('Model output must be one finite risk score in [0,1] per input row')
        return scores
