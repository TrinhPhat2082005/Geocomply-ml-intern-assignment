"""Discrete-event schedule: skip idle time, measure real one-flow service time."""

from collections import deque
from pathlib import Path
import time

from pipeline.src.clock import EventSchedule
from pipeline.src.engine import Processor, open_sink
from pipeline.src.metrics import Metrics
from pipeline.src.source import read_records


def run_virtual(service, input_path, output_dir, *, queue_size=1024, progress_every=500):
    if queue_size < 1:
        raise ValueError('Queue size must be positive')
    folder, source = Path(output_dir), Path(input_path)
    file_format = 'jsonl' if source.suffix.lower() in {'.jsonl', '.ndjson'} else 'csv'
    sink = open_sink(service, source, folder / 'scores.jsonl', folder / 'errors.jsonl',
                     folder / 'checkpoint.json', file_format, extra_identity={'clock': 'virtual'})
    metrics = Metrics(folder / 'timings.csv')
    processor = Processor(service, sink, metrics, queue_capacity=queue_size)
    schedule, waiting = EventSchedule(), deque()
    iterator = iter(read_records(source, file_format))
    received, peak, now = 0, 0, 0.0
    started = time.perf_counter()

    def advance():
        record = next(iterator, None)
        return (record, schedule.due(record)) if record is not None else None

    try:
        upcoming = advance()
        while upcoming is not None or waiting:
            if waiting:
                record, due = waiting.popleft()
            else:
                record, due = upcoming
                now = max(now, due)
                received += 1
                upcoming = advance()
            duration = processor.process(record, due, due, now, virtual=True)
            finish = now + duration
            # Arrivals during the measured service occupy the queue. They do
            # not wait for inference to finish before being admitted/rejected.
            while upcoming is not None and upcoming[1] < finish:
                arriving, arrival = upcoming
                received += 1
                if len(waiting) < queue_size:
                    waiting.append((arriving, arrival))
                    peak = max(peak, len(waiting))
                else:
                    processor.process(arriving, arrival, arrival, arrival, virtual=True, reject=True)
                upcoming = advance()
            now = finish
            if progress_every and sink.state['records'] % progress_every == 0:
                print(f"clock_ao: {sink.state['records']:,} flows committed", flush=True)
    finally:
        sink.close()
        metrics.close()
        close = getattr(iterator, 'close', None)
        if close:
            close()
    elapsed = time.perf_counter() - started
    return {'status': 'completed', 'clock': 'virtual', 'queue_capacity': queue_size,
            'received_this_run': received, 'processed_this_run': sink.state['records'],
            'total_committed': sink.state['records'], 'checkpoint_sequence': sink.state['sequence'],
            'queue_peak_observed': peak, 'elapsed_seconds': elapsed,
            'records_per_wall_second': received / elapsed if elapsed else 0.0,
            'logical_span_seconds': schedule.previous, 'logical_completion_seconds': now,
            'invalid_timestamps': schedule.invalid_timestamps,
            'backward_timestamps_clamped': schedule.backward_timestamps,
            'model_version': service.settings.model_version, 'threshold': service.settings.threshold,
            'clock_limitations': 'Discrete-event single-server simulation with measured RF/transform/sink service. '
                'Idle gaps are skipped. Real producer scheduling, OS contention and rejection-writer contention '
                'are not reproduced; use the real replay and fault tests for these.', **metrics.summary()}
