"""Full-stream virtual-clock evaluation and output auditing."""

from __future__ import annotations

import argparse
import csv
import hashlib
import importlib.metadata
import json
import os
import platform
import sys
import time
from collections import Counter, deque
from datetime import datetime, timezone
from pathlib import Path

from pipeline.src.clock import EventSchedule
from pipeline.src.metrics import write_summary
from pipeline.src.runner import run_stream
from pipeline.src.service import ScoringService
from pipeline.src.source import read_records
from pipeline.test.virtual import run_virtual
from utils.filter import FEATURE_COLUMNS


def audit_outputs(source, folder, threshold):
    expected = {r.sequence: r for r in read_records(source, 'jsonl' if source.suffix == '.jsonl' else 'csv')}
    seen, violations, errors, missing = Counter(), [], Counter(), Counter()
    scored = flagged = 0
    for name in ('scores.jsonl', 'errors.jsonl'):
        with (folder / name).open(encoding='utf-8') as handle:
            for text in handle:
                row = json.loads(text)
                sequence = row.get('source_sequence')
                seen[sequence] += 1
                original = expected.get(sequence)
                if original is None:
                    violations.append(f'Unexpected source sequence {sequence}')
                elif row.get('session_id') != ((original.payload or {}).get('session_id') or None):
                    violations.append(f'Session id mismatch at {sequence}')
                if name == 'scores.jsonl':
                    scored += 1
                    score = row.get('risk_score')
                    if type(score) not in (int, float) or not 0 <= score <= 1:
                        violations.append(f'Invalid score at {sequence}')
                    elif type(row.get('prediction')) is not int or row['prediction'] != int(score >= threshold):
                        violations.append(f'Threshold mismatch at {sequence}')
                    if row.get('status') != 'ok' or row.get('threshold') != threshold or not row.get('model_version'):
                        violations.append(f'Invalid success metadata at {sequence}')
                    fields = row.get('data_missing')
                    if not isinstance(fields, list) or len(fields) != len(set(fields)) or set(fields) - set(FEATURE_COLUMNS):
                        violations.append(f'Invalid missing metadata at {sequence}')
                    else:
                        missing.update(fields)
                    flagged += int(row.get('prediction') == 1)
                else:
                    errors[row.get('type_error')] += 1
                    if row.get('type_error') not in {'queue_full', 'Can_not_detect'} or row.get('risk_score') is not None or row.get('prediction') is not None:
                        violations.append(f'Invalid failure at {sequence}')
                    if original and row.get('raw_flow') != original.payload:
                        violations.append(f'Raw flow not retained at {sequence}')
                    if original and original.raw_text is not None and row.get('raw_text') != original.raw_text:
                        violations.append(f'Raw malformed text not retained at {sequence}')
    missing_sequences = sorted(set(expected) - set(seen))
    duplicates = sorted(k for k, v in seen.items() if v != 1)
    return {'passed': not violations and not missing_sequences and not duplicates,
            'input_flows': len(expected), 'scored': scored, 'errors': sum(errors.values()),
            'coverage': len(set(seen) & set(expected)) / len(expected) if expected else 1.0,
            'scoring_coverage': scored / len(expected) if expected else 1.0,
            'flagged': flagged, 'flagged_rate': flagged / scored if scored else None,
            'error_types': dict(errors), 'missing_features': dict(missing),
            'missing_sequences': missing_sequences, 'duplicate_sequences': duplicates, 'violations': violations}


def report(folder, summary):
    audit = summary['audit']
    latency = summary['latency']
    lines = ['# Pipeline evaluation', '',
        f"- Mode: `{summary['clock']}`; RF `{summary['model_version']}`; threshold `{summary['threshold']}`.",
        f"- Input / scored / errors: **{audit['input_flows']} / {audit['scored']} / {audit['errors']}**.",
        f"- Output audit: **{'PASS' if audit['passed'] else 'FAIL'}**; coverage **{audit['coverage']:.2%}**.",
        f"- Total execution: **{summary['total_execution_seconds']:.3f} s**; model load: **{summary['model_load_seconds']:.3f} s**.",
        f"- Processing/replay wall time: **{summary['elapsed_seconds']:.3f} s**; scheduled span: **{summary['logical_span_seconds']:.3f} s**; original span: **{summary.get('original_span_seconds', summary['logical_span_seconds']):.3f} s**.",
        f"- Evaluation throughput: **{audit['input_flows'] / summary['elapsed_seconds']:.3f} flow/wall-second** (includes real idle waits in replay).",
        f"- Queue capacity / peak: **{summary['queue_capacity']} / {summary['queue_peak_observed']}**.",
        f"- Alerts: **{audit['flagged']}**; alert rate **{audit['flagged_rate']:.2%}**." if audit['flagged_rate'] is not None else '- No scores.',
        '', '| Stage (ms/flow) | Mean | P50 | P95 | P99 | Max |', '| --- | ---: | ---: | ---: | ---: | ---: |']
    for name, values in latency.items():
        if values:
            lines.append('| ' + name + ' | ' + ' | '.join(f'{values[k]:.3f}' for k in ('mean','p50','p95','p99','max')) + ' |')
    lines += ['', 'Service includes validation/transform, model inference, output flush/fsync and checkpoint commit. '
              'Diagnostic CSV/report overhead is included in total wall time, excluded from per-flow service. '
              'Virtual-clock latency includes queue wait. HTTP server latency starts at server admission; '
              'sender emission lag/HTTP ack are recorded separately in emissions.csv.', '',
              'Stream has no labels: alert rate is not FPR. ACC/F1/FPR/attack recall belong to the labelled account-split training evaluation.', '',
              'Missing timestamp: emit at the previous scheduled instant; preserve the raw missing value. '
              'Backward timestamp: clamp schedule to the previous instant and count it. No raw timestamp is rewritten.', '',
              summary.get('clock_limitations', 'Real timestamps at speed 1; OS wake-up and producer scheduling are measured, not assumed exact.'), '',
              ('This evaluation uses HTTP between independent sender and inference processes. ' if summary['clock'] == 'http'
               else 'This evaluation simulates a single-worker schedule while measuring real service time. ')
              + 'It does not certify a production SLA or performance at 100x arrival rate. '
              'A deployment at higher load needs burst/load measurement, disk capacity/rotation, durable ingress and worker scaling.', '',
              'Detailed files: `summary.json`, `audit.json`, `timings.csv`, `scores.jsonl`, `errors.jsonl`, `checkpoint.json`.']
    (folder / 'RESULT.md').write_text('\n'.join(lines) + '\n', encoding='utf-8')
    (folder / 'REPORT.md').unlink(missing_ok=True)


def build_index(root):
    lines = ['# Pipeline results', '']
    for name in ('output_clock_ao', 'output_replay'):
        path = root / name / 'summary.json'
        if path.exists():
            result = json.loads(path.read_text(encoding='utf-8'))
            lines += [f"- {name}: {result['records']} flows, {result['scored']} scores, {result['errors']} errors.",
                      f"- Total execution: {result['total_execution_seconds']:.3f}s; see {name}/RESULT.md."]
    tests = root / 'test_report.json'
    if tests.exists():
        result = json.loads(tests.read_text(encoding='utf-8'))
        lines += [f"- Regression tests: {result['tests']}; passed={result['passed']}."]
    lines += ['', 'See README.md for definitions. Stream is unlabelled; alert rate is not FPR.']
    (root / 'RESULT.md').write_text('\n'.join(lines)+'\n', encoding='utf-8')
    (root / 'RESULTS.md').unlink(missing_ok=True)


def print_completion(summary, output_root, output_name):
    """Show the audit outcome and result paths, translating the Compose mount."""
    audit = summary['audit']
    title = 'HTTP replay' if summary['clock'] == 'http' else 'Virtual clock'
    if not audit['passed']:
        outcome = f'FAILED: {title} output audit did not pass.'
    elif summary['errors']:
        outcome = f'Completed with errors: {title}; inspect errors.jsonl.'
    else:
        outcome = f'Done! {title} completed; audit PASS.'
    print(f"\n{outcome} {summary['scored']}/{audit['input_flows']} flows scored; "
          f"{summary['errors']} errors.", flush=True)
    host_root = os.getenv('PIPELINE_HOST_OUTPUT_ROOT')
    folder = Path(host_root or output_root) / output_name
    print('Results on host (relative to repository root):' if host_root else 'Results:', flush=True)
    for label, name in [('Result', 'RESULT.md'), ('Scores', 'scores.jsonl'), ('Timing', 'timings.csv')]:
        print(f'  {label}: {(folder / name).as_posix()}', flush=True)
    if summary['errors'] or not audit['passed']:
        print(f"  Errors: {(folder / 'errors.jsonl').as_posix()}", flush=True)
        print(f"  Audit:  {(folder / 'audit.json').as_posix()}", flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description='Full-stream virtual-clock evaluation')
    parser.add_argument('--mode', choices=['clock'], default='clock')
    parser.add_argument('--input', type=Path, default=Path('data/stream_sessions.csv'))
    parser.add_argument('--config', type=Path, default=Path('pipeline/config.json'))
    parser.add_argument('--output-root', type=Path, default=Path('evaluation'))
    parser.add_argument('--queue-size', type=int, default=1024)
    args = parser.parse_args(argv)
    started = time.perf_counter()
    folder = args.output_root / 'output_clock_ao'
    loading = time.perf_counter()
    service = ScoringService.load(args.config)
    load_seconds = time.perf_counter() - loading
    summary = run_virtual(service, args.input, folder, queue_size=args.queue_size)
    summary.update(model_load_seconds=load_seconds, created_at=datetime.now(timezone.utc).isoformat(),
        input_path=str(args.input), source_sha256=hashlib.sha256(args.input.read_bytes()).hexdigest(),
        config_fingerprint=service.settings.fingerprint,
        runtime={'python':sys.version, 'platform':platform.platform(),
                 'packages':{name:importlib.metadata.version(name) for name in ('numpy','pandas','scikit-learn','joblib')}})
    summary['audit'] = audit_outputs(args.input, folder, service.settings.threshold)
    summary['total_execution_seconds'] = time.perf_counter() - started
    write_summary(folder / 'audit.json', summary['audit'])
    write_summary(folder / 'summary.json', summary)
    report(folder, summary)
    build_index(args.output_root)
    print(json.dumps({k:summary[k] for k in ('clock','records','scored','errors','elapsed_seconds','total_execution_seconds')},ensure_ascii=False))
    print_completion(summary, args.output_root, 'output_clock_ao')
    return 0 if summary['audit']['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
