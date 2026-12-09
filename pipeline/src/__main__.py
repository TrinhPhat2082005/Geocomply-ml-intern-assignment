"""Production file source: timestamp replay by default, explicit burst for load tests."""

import argparse
import json
import os
import sys
import time
from pathlib import Path

from .metrics import write_summary
from .runner import run_stream
from .service import ScoringService


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, default=Path(os.getenv('PIPELINE_CONFIG', 'pipeline/config.json')))
    parser.add_argument('--input', type=Path, default=Path('data/stream_sessions.csv'))
    parser.add_argument('--format', choices=['csv', 'jsonl'])
    parser.add_argument('--output-dir', type=Path, default=Path(os.getenv('PIPELINE_OUTPUT_DIR', 'pipeline/output/live')))
    parser.add_argument('--queue-size', type=int, default=1024)
    parser.add_argument('--resume', action='store_true')
    parser.add_argument('--arrival-mode', choices=['event', 'burst'], default='event')
    parser.add_argument('--speed', type=float, default=1.0, help='Divide event gaps by this factor; 1 preserves original gaps')
    args = parser.parse_args(argv)
    started = time.perf_counter()
    try:
        loading = time.perf_counter()
        service = ScoringService.load(args.config)
        load_seconds = time.perf_counter() - loading
        folder = args.output_dir
        summary = run_stream(service, args.input, folder / 'scores.jsonl', folder / 'errors.jsonl',
            file_format=args.format, queue_size=args.queue_size, checkpoint=folder / 'checkpoint.json',
            resume=args.resume, metrics_path=folder / ('timings_resume.csv' if args.resume else 'timings.csv'),
            arrival_mode=args.arrival_mode, replay_speed=args.speed)
        summary.update(model_load_seconds=load_seconds, total_execution_seconds=time.perf_counter() - started)
        write_summary(folder / ('summary_resume.json' if args.resume else 'summary.json'), summary)
        print(json.dumps(summary, ensure_ascii=False, allow_nan=False))
        return 0
    except KeyboardInterrupt:
        print('Interrupted; durable checkpoint can be resumed with the same arguments and --resume.', file=sys.stderr)
        return 130
    except Exception as error:
        print(f'Pipeline failed (not all input was acknowledged): {error}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
