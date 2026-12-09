"""One producer, bounded nonblocking queue, one immediate per-flow RF worker."""

from __future__ import annotations

import math
import queue
import threading
import time
from pathlib import Path

from .clock import EventSchedule
from .engine import Processor, open_sink
from .metrics import Metrics
from .source import read_records


def run_stream(service, input_path, output_path, error_path, *, file_format=None,
               queue_size=1024, checkpoint=None, resume=False, metrics_path=None,
               arrival_mode='event', replay_speed=1.0, records=None, selection=None):
    if queue_size < 1 or not math.isfinite(replay_speed) or replay_speed <= 0:
        raise ValueError('Queue size and replay speed must be positive')
    if arrival_mode not in {'event', 'burst'}:
        raise ValueError('arrival_mode must be event or burst')
    if records is not None and resume:
        raise ValueError('Segment replay does not support resume')
    source = Path(input_path).resolve()
    file_format = file_format or ('jsonl' if source.suffix.lower() in {'.jsonl', '.ndjson'} else 'csv')
    sink = open_sink(service, source, output_path, error_path, checkpoint, file_format, resume,
                     {'arrival_mode': arrival_mode, 'replay_speed': replay_speed, 'selection': selection})
    metrics = Metrics(Path(metrics_path) if metrics_path else None)
    processor = Processor(service, sink, metrics, queue_capacity=queue_size)
    initial = dict(sink.state)
    incoming = queue.Queue(maxsize=queue_size)
    stopped, producer_done = threading.Event(), threading.Event()
    failures, schedule = [], EventSchedule()
    stats = {'received_this_run': 0, 'queue_peak_observed': 0}
    origin = time.perf_counter()
    iterator = records if records is not None else read_records(source, file_format,
        offset=initial['offset'], sequence=initial['sequence'], line=initial['line'])

    def produce():
        try:
            for record in iterator:
                if stopped.is_set():
                    break
                if sink.is_completed(record.sequence):
                    continue
                due = schedule.due(record) / replay_speed if arrival_mode == 'event' else 0.0
                if stopped.wait(max(0, origin + due - time.perf_counter())):
                    break
                received = time.perf_counter() - origin
                stats['received_this_run'] += 1
                try:
                    incoming.put_nowait((record, due, received))
                    stats['queue_peak_observed'] = max(stats['queue_peak_observed'], incoming.qsize())
                except queue.Full:
                    processor.process(record, due, received, time.perf_counter() - origin, reject=True)
        except Exception as error:
            failures.append(error)
        finally:
            producer_done.set()

    producer = threading.Thread(target=produce, name='session-source', daemon=True)
    producer.start()
    try:
        while not producer_done.is_set() or not incoming.empty():
            try:
                record, due, received = incoming.get(timeout=.05)
            except queue.Empty:
                continue
            processor.process(record, due, received, time.perf_counter() - origin)
        if failures:
            raise RuntimeError(f'Input/archive failed: {failures[0]}') from failures[0]
    finally:
        stopped.set()
        producer.join()  # Stop waits are interruptible; no writer may outlive sink.
        sink.close()
        metrics.close()
    elapsed = time.perf_counter() - origin
    return {'status': 'completed', 'clock': 'real', 'arrival_mode': arrival_mode,
            'replay_speed': replay_speed, 'queue_capacity': queue_size, **stats,
            'processed_this_run': sink.state['records'] - initial['records'],
            'total_committed': sink.state['records'], 'checkpoint_sequence': sink.state['sequence'],
            'elapsed_seconds': elapsed, 'logical_span_seconds': schedule.previous / replay_speed,
            'records_per_wall_second': stats['received_this_run'] / elapsed if elapsed else 0.0,
            'invalid_timestamps': schedule.invalid_timestamps,
            'backward_timestamps_clamped': schedule.backward_timestamps,
            'model_version': service.settings.model_version, 'threshold': service.settings.threshold,
            **metrics.summary()}
