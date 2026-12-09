"""Run the HTTP replay with two local processes when Docker is unavailable."""

import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time

from pipeline.test.http_replay import run_replay
from pipeline.src.metrics import write_summary
from pipeline.test.evaluate import print_completion


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', type=Path, default=Path('data/stream_sessions.csv'))
    parser.add_argument('--output-root', type=Path, default=Path('evaluation'))
    parser.add_argument('--count', type=int, default=100)
    parser.add_argument('--gap-cap-seconds', type=float, default=.1)
    parser.add_argument('--queue-size', type=int, default=1024)
    args = parser.parse_args(argv)
    args.output_root.mkdir(parents=True, exist_ok=True)
    # Let the OS select a local demo port. A concurrent bind can still fail; the
    # server exits visibly and readiness times out instead of talking to a peer.
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        port = probe.getsockname()[1]
    environment = os.environ.copy()
    environment['PYTHONPATH'] = os.pathsep.join(str(Path(p).resolve()) for p in sys.path
        if p and Path(p).resolve().name == '.training_runtime')
    environment['PYTHONUTF8'] = '1'
    command = [sys.executable, '-m', 'pipeline.src.http_server', '--port', str(port),
               '--output-dir', str(args.output_root/'output_replay'), '--queue-size', str(args.queue_size)]
    with (args.output_root/'http_server.log').open('w', encoding='utf-8') as log:
        server = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, env=environment)
        started = time.perf_counter()
        try:
            result = run_replay(f'http://127.0.0.1:{port}', args.input, args.output_root,
                                count=args.count, gap_cap_seconds=args.gap_cap_seconds)
            result['execution_environment'] = 'two local OS processes; not Docker containers'
            write_summary(args.output_root/'output_replay/summary.json', result)
            print(json.dumps({'flows':result['records'],'scored':result['scored'],'errors':result['errors'],
                              'local_demo_seconds':time.perf_counter()-started,'audit':result['audit']['passed']}))
            print_completion(result, args.output_root, 'output_replay')
            return 0 if result['audit']['passed'] else 1
        finally:
            server.terminate()
            try:
                server.wait(timeout=20)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait(timeout=5)


if __name__ == '__main__':
    raise SystemExit(main())
