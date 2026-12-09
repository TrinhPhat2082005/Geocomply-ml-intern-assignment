"""Demo HTTP ingress with one bounded queue and one long-lived RF worker.

202 acknowledges RAM admission, not a durable score. Retries are idempotent
within one run. Durable ingress and cross-restart replay are production work.
"""

from __future__ import annotations

import argparse
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import queue
import signal
import threading
import time
import uuid
from pathlib import Path

from .engine import Processor
from .metrics import Metrics, write_summary
from .service import ScoringService
from .sink import JsonlSink
from .source import SourceRecord


class HTTPRun:
    def __init__(self, service, output_dir, *, queue_size=1024, max_records=100_000, model_load_seconds=0):
        if queue_size < 1 or max_records < 1:
            raise ValueError('Queue capacity and max_records must be positive')
        self.service, self.folder = service, Path(output_dir).resolve()
        self.folder.mkdir(parents=True, exist_ok=True)
        self.run_id = uuid.uuid4().hex
        self.origin = time.perf_counter()
        self.model_load_seconds = model_load_seconds
        self.queue = queue.Queue(maxsize=queue_size)
        self.max_records = max_records
        self.lock = threading.RLock()
        self.requests = {}
        self.expected = None
        self.closed = False
        self.fatal = None
        self.peak = 0
        self.done, self.stop = threading.Event(), threading.Event()
        self.sink = JsonlSink(self.folder/'scores.jsonl', self.folder/'errors.jsonl',
            self.folder/'checkpoint.json', {'source':'http', 'run_id':self.run_id,
                                           'model_config':service.settings.fingerprint})
        self.metrics = Metrics(self.folder/'timings.csv')
        self.processor = Processor(service, self.sink, self.metrics, queue_capacity=queue_size)
        self.worker = threading.Thread(target=self._work, name='http-rf-worker', daemon=True)
        self.worker.start()

    def submit(self, envelope):
        if not isinstance(envelope, dict) or envelope.get('run_id') != self.run_id:
            raise ValueError('Unknown run_id; query /health before sending')
        sequence = envelope.get('sequence')
        if type(sequence) is not int or not 1 <= sequence <= self.max_records:
            raise ValueError('sequence must be an integer in the configured run limit')
        if 'raw_flow' not in envelope:
            raise ValueError('raw_flow is required')
        digest = hashlib.sha256(json.dumps(envelope, sort_keys=True, allow_nan=False).encode()).hexdigest()
        with self.lock:
            if self.fatal:
                raise RuntimeError(self.fatal)
            old = self.requests.get(sequence)
            if old:
                if old['digest'] != digest:
                    raise ValueError('Conflicting payload for an existing sequence')
                return {'run_id':self.run_id, 'sequence':sequence, 'duplicate':True, 'status':old['status']}
            if self.closed:
                raise ValueError('Run input is closed')
            received = time.perf_counter() - self.origin
            record = SourceRecord(sequence, sequence, sequence+1, envelope['raw_flow'])
            try:
                self.queue.put_nowait((record, received))
                status = 'queued'
                self.peak = max(self.peak, self.queue.qsize())
            except queue.Full:
                try:
                    self.processor.process(record, received, received, time.perf_counter()-self.origin, reject=True)
                except Exception as error:
                    self.fatal = f'Error archive failed: {error}'
                    raise RuntimeError(self.fatal) from error
                status = 'queue_full'
            self.requests[sequence] = {'digest':digest, 'status':status}
            return {'run_id':self.run_id, 'sequence':sequence, 'duplicate':False, 'status':status}

    def finish(self, run_id, expected):
        with self.lock:
            if run_id != self.run_id or type(expected) is not int or not 0 < expected <= self.max_records:
                raise ValueError('Invalid run_id or expected flow count')
            if set(self.requests) != set(range(1, expected+1)):
                raise ValueError('Finish requires exactly sequences 1..expected; input is incomplete')
            if self.expected is not None and expected != self.expected:
                raise ValueError('Conflicting finish count')
            self.expected, self.closed = expected, True
        return self.status()

    def status(self):
        with self.lock:
            return {'run_id':self.run_id, 'status':'failed' if self.fatal else 'completed' if self.done.is_set() else 'receiving',
                    'received':len(self.requests), 'committed':self.sink.state['records'],
                    'queue_depth':self.queue.qsize(), 'queue_peak':self.peak, 'error':self.fatal}

    def _work(self):
        try:
            while not self.stop.is_set() or not self.queue.empty():
                try:
                    record, received = self.queue.get(timeout=.02)
                except queue.Empty:
                    record = None
                if record is not None:
                    try:
                        self.processor.process(record, received, received, time.perf_counter()-self.origin)
                        with self.lock:
                            self.requests[record.sequence]['status'] = 'committed'
                    finally:
                        self.queue.task_done()
                with self.lock:
                    complete = self.closed and self.expected is not None and self.sink.state['records'] == self.expected
                if complete and not self.done.is_set():
                    summary = {'status':'completed', 'clock':'http', 'run_id':self.run_id,
                        'queue_capacity':self.queue.maxsize, 'queue_peak_observed':self.peak,
                        'received_this_run':len(self.requests), 'total_committed':self.sink.state['records'],
                        'checkpoint_sequence':self.sink.state['sequence'],
                        'elapsed_seconds':time.perf_counter()-self.origin,
                        'model_load_seconds':self.model_load_seconds,
                        'model_version':self.service.settings.model_version, 'threshold':self.service.settings.threshold,
                        'config_fingerprint':self.service.settings.fingerprint,
                        'latency_origin':'HTTP server admission to durable output; sender emission timings are separate',
                        **self.metrics.summary()}
                    write_summary(self.folder/'server_summary.json', summary)
                    self.done.set()
        except Exception as error:
            with self.lock:
                self.fatal, self.closed = f'Worker/storage failed: {error}', True

    def close(self):
        with self.lock:
            self.closed = True
        self.stop.set()
        self.worker.join()
        self.metrics.close()
        self.sink.close()


def make_server(app, host='127.0.0.1', port=8080):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def reply(self, status, payload):
            body = json.dumps(payload, allow_nan=False).encode('utf-8')
            self.send_response(status)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass  # Client can retry with the same run_id/sequence/payload.

        def do_GET(self):
            if self.path not in {'/health','/status'}:
                return self.reply(404, {'error':'Unknown endpoint'})
            self.reply(503 if app.fatal else 200, app.status())

        def do_POST(self):
            try:
                length = int(self.headers.get('Content-Length', '0'))
                if not 0 < length <= 1_000_000:
                    raise ValueError('Body must be 1..1000000 bytes')
                self.connection.settimeout(10)
                def invalid_constant(value):
                    raise ValueError(f'Invalid JSON number: {value}')
                body = json.loads(self.rfile.read(length), parse_constant=invalid_constant)
                if self.path == '/sessions':
                    return self.reply(202, app.submit(body))
                if self.path == '/finish':
                    if not isinstance(body, dict):
                        raise ValueError('Finish body must be an object')
                    return self.reply(202, app.finish(body.get('run_id'), body.get('expected')))
                self.reply(404, {'error':'Unknown endpoint'})
            except (ValueError, TypeError, UnicodeDecodeError) as error:
                self.reply(400, {'error':str(error)})
            except Exception as error:
                self.reply(503, {'error':str(error)})

    server = ThreadingHTTPServer((host, port), Handler)
    server.daemon_threads = False
    return server


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=8080)
    parser.add_argument('--config', type=Path, default=Path('pipeline/config.json'))
    parser.add_argument('--output-dir', type=Path, default=Path('evaluation/output_replay'))
    parser.add_argument('--queue-size', type=int, default=1024)
    args = parser.parse_args(argv)
    loading = time.perf_counter()
    service = ScoringService.load(args.config)
    app = HTTPRun(service, args.output_dir, queue_size=args.queue_size, model_load_seconds=time.perf_counter()-loading)
    server = make_server(app, args.host, args.port)
    stop = threading.Event()
    def request_stop(*_):
        stop.set()
    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    server.timeout = .2
    print(json.dumps({'status':'ready','host':args.host,'port':server.server_port,'run_id':app.run_id}), flush=True)
    try:
        while not stop.is_set() and not app.fatal:
            server.handle_request()
    finally:
        server.server_close()
        app.close()
    if app.fatal:
        print(app.fatal, flush=True)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
