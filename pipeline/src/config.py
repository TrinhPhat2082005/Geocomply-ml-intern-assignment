"""Load model/preprocessing configuration; no training happens here."""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class Settings:
    config_path: Path
    model_path: Path
    preprocessing_path: Path
    numeric_defaults_path: Path
    model_factory: str
    model_options: dict[str, Any]
    model_version: str
    threshold: float
    fingerprint: str


def load_settings(path: str | Path) -> Settings:
    path = Path(path).resolve()
    values = json.loads(path.read_text(encoding='utf-8'))
    if values.get('schema_version') != 1:
        raise ValueError('Unsupported pipeline config schema_version')
    model = (path.parent / values['model_path']).resolve()
    preprocessing = (path.parent / values['preprocessing_path']).resolve()
    numeric_defaults = (path.parent / values['numeric_defaults_path']).resolve()
    digests = {}
    for name, artifact in [('model', model), ('preprocessing', preprocessing), ('numeric_defaults', numeric_defaults)]:
        digest = hashlib.sha256(artifact.read_bytes()).hexdigest()
        expected = values.get(name + '_sha256')
        if expected and digest != expected:
            raise ValueError(f'{name} artifact SHA-256 mismatch: {artifact.name}')
        digests[name] = digest
    threshold = float(values['threshold'])
    if not math.isfinite(threshold) or not 0 <= threshold <= 1:
        raise ValueError('threshold must be finite and in [0, 1]')
    factory = values.get('model_factory', 'pipeline.src.model:load_sklearn')
    options = values.get('model_options', {})
    if not isinstance(factory, str) or ':' not in factory or not isinstance(options, dict):
        raise ValueError('model_factory must be module:function; model_options must be an object')
    model_version = str(values['model_version'])
    if not model_version:
        raise ValueError('model_version must not be empty')
    fingerprint = hashlib.sha256(json.dumps({
        'artifacts': digests, 'factory': factory, 'options': options, 'model_version': model_version,
        'threshold': threshold, 'schema_version': 1,
    }, sort_keys=True, allow_nan=False).encode()).hexdigest()
    return Settings(config_path=path, model_path=model, preprocessing_path=preprocessing,
                    numeric_defaults_path=numeric_defaults, model_factory=factory, model_options=options,
                    model_version=model_version, threshold=threshold, fingerprint=fingerprint)
