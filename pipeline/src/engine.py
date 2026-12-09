"""Identical scoring, output and error handling for both clock implementations."""

import sys
import time
from pathlib import Path

from .sink import JsonlSink
from .source import source_identity


def open_sink(service, source, output, errors, checkpoint, file_format, resume=False, extra_identity=None):
    source, output, errors = map(lambda p: Path(p).resolve(), (source, output, errors))
    checkpoint = Path(checkpoint).resolve() if checkpoint is not None else None
    destinations = [output, errors, *([checkpoint] if checkpoint else [])]
    protected = {source, service.settings.model_path, service.settings.preprocessing_path,
                 service.settings.numeric_defaults_path, service.settings.config_path}
    if len(set(destinations)) != len(destinations) or any(p in protected for p in destinations):
        raise ValueError('Output paths must be distinct and must not overwrite input/config/model/preprocessing/defaults')
    identity = {'source': source_identity(source, file_format), 'model_config': service.settings.fingerprint,
                'output': str(output), 'errors': str(errors), **(extra_identity or {})}
    return JsonlSink(output, errors, checkpoint, identity, resume=resume)


class Processor:
    def __init__(self, service, sink, metrics, queue_capacity=None):
        self.service, self.sink, self.metrics = service, sink, metrics
        self.queue_capacity = queue_capacity

    def process(self, record, scheduled, received, started, *, virtual=False, reject=False):
        begin = time.perf_counter()
        if reject:
            result = self.service.error(record.payload, 'Queue capacity exceeded', stage='enqueue', type_error='queue_full')
            timings = {'transform_ms': 0.0, 'inference_ms': 0.0}
        elif record.error is not None:
            result = self.service.error(record.payload, record.error, stage='source')
            timings = {'transform_ms': 0.0, 'inference_ms': 0.0}
        else:
            result, timings = self.service.score_one(record.payload)
        result.update(source_sequence=record.sequence, source_line=record.line, source_offset=record.offset)
        if result['status'] == 'error':
            if record.raw_text is not None:
                result['raw_text'] = record.raw_text
            print(f"Có flow chưa được inference: sequence={record.sequence}, session={result.get('session_id')}, "
                  f"type_error={result['type_error']}, stage={result['stage']}, "
                  f"queue_capacity={self.queue_capacity}, error_output={self.sink.error_path}", file=sys.stderr, flush=True)
        sink_start = time.perf_counter()
        # Storage/checkpoint exceptions are fatal operational errors, never hidden
        # as successfully archived per-flow exceptions.
        self.sink.commit([result], record)
        done = time.perf_counter()
        duration = done - begin
        timings.update(sink_ms=(done - sink_start) * 1000, service_ms=duration * 1000)
        self.metrics.add(record, result, scheduled, received, started, started + duration, timings)
        return duration
