"""Streaming diagnostics; successful output remains separate from measurements."""

from collections import Counter, deque
import csv
import json
import threading
from pathlib import Path

import numpy as np


class Metrics:
    columns = ('source_sequence', 'session_id', 'status', 'type_error', 'scheduled_s',
               'received_s', 'started_s', 'finished_s', 'emission_lag_ms', 'queue_wait_ms',
               'transform_ms', 'inference_ms', 'sink_ms', 'service_ms', 'end_to_end_ms')

    def __init__(self, path: Path | None):
        self.lock = threading.Lock()
        self.handle = None
        self.counts = Counter(records=0, scored=0, errors=0, flagged=0, flows_with_fallback=0)
        self.missing, self.error_types = Counter(), Counter()
        self.service_seconds_total = 0.0
        self.values = {key: deque(maxlen=100_000) for key in self.columns if key.endswith('_ms')}
        if path is not None:
            path.parent.mkdir(parents=True, exist_ok=True)
            self.handle = path.open('w', encoding='utf-8', newline='')
            self.writer = csv.DictWriter(self.handle, fieldnames=self.columns)
            self.writer.writeheader()

    def add(self, record, result, scheduled, received, started, finished, timings):
        row = dict(source_sequence=record.sequence, session_id=result.get('session_id'),
                   status=result['status'], type_error=result.get('type_error', ''),
                   scheduled_s=scheduled, received_s=received, started_s=started, finished_s=finished,
                   emission_lag_ms=max(0, received - scheduled) * 1000,
                   queue_wait_ms=max(0, started - received) * 1000,
                   end_to_end_ms=max(0, finished - scheduled) * 1000, **timings)
        with self.lock:
            self.counts['records'] += 1
            self.counts['scored' if result['status'] == 'ok' else 'errors'] += 1
            self.counts['flagged'] += int(result.get('prediction') == 1)
            self.counts['flows_with_fallback'] += int(bool(result.get('data_missing')))
            self.missing.update(result.get('data_missing') or [])
            self.service_seconds_total += timings['service_ms'] / 1000
            if result.get('type_error'):
                self.error_types[result['type_error']] += 1
            for key, values in self.values.items():
                values.append(row[key])
            if self.handle:
                self.writer.writerow(row)
                self.handle.flush()

    def summary(self):
        distributions = {}
        for name, values in self.values.items():
            array = np.asarray(values, dtype=float)
            distributions[name] = ({'mean': float(array.mean()), 'p50': float(np.quantile(array, .5)),
                                    'p95': float(np.quantile(array, .95)), 'p99': float(np.quantile(array, .99)),
                                    'max': float(array.max())} if len(array) else None)
        return {**dict(self.counts), 'error_types': dict(self.error_types),
                'measured_service_seconds_total': self.service_seconds_total,
                'missing_features': dict(self.missing), 'latency': distributions,
                'latency_sample_policy': 'all flows up to 100000; most recent 100000 thereafter'}

    def close(self):
        if self.handle:
            self.handle.close()


def write_summary(path, summary):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(summary, ensure_ascii=False, indent=2, allow_nan=False) + '\n', encoding='utf-8')
