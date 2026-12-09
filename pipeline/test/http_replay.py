"""Replay a substantial contiguous segment to an independent HTTP RF worker."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
from pathlib import Path
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from pipeline.src.clock import EventSchedule
from pipeline.src.metrics import write_summary
from pipeline.src.source import read_records
from pipeline.test.evaluate import audit_outputs, build_index, report, print_completion


def prepare_segment(source, folder, *, count=100, gap_cap_seconds=.1):
    """Densest original contiguous N rows; cap only long gaps in demo schedule."""
    if type(count) is not int or count < 2 or not math.isfinite(gap_cap_seconds) or gap_cap_seconds < 0:
        raise ValueError('count >= 2 and finite gap_cap_seconds >= 0 are required; 0 preserves gaps')
    source, folder = Path(source), Path(folder)
    records = list(read_records(source, 'csv'))
    if len(records) < count:
        raise ValueError(f'Need {count} records, input contains {len(records)}')
    schedule, arrivals, valid = EventSchedule(), [], []
    for record in records:
        invalid = schedule.invalid_timestamps
        arrivals.append(schedule.due(record))
        valid.append(invalid == schedule.invalid_timestamps)
    candidates = [(arrivals[i+count-1]-arrivals[i], i) for i in range(len(records)-count+1)
                  if valid[i] and valid[i+count-1] and arrivals[i+count-1] > arrivals[i]]
    if not candidates:
        raise ValueError('No positive-span segment with valid boundary timestamps')
    original_span, start = min(candidates)
    chosen = records[start:start+count]
    original = [value-arrivals[start] for value in arrivals[start:start+count]]
    due, capped = [0.0], 0
    for previous, current in zip(original, original[1:]):
        gap = current-previous
        cap = min(gap, gap_cap_seconds) if gap_cap_seconds else gap
        capped += int(cap < gap)
        due.append(due[-1]+cap)
    folder.mkdir(parents=True, exist_ok=True)
    with source.open(encoding='utf-8-sig', newline='') as handle:
        fields = next(csv.reader(handle))
    with (folder/'replay_segment.csv').open('w', encoding='utf-8', newline='') as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(record.payload for record in chosen)
    selection = {'flows':count, 'source_start_sequence':chosen[0].sequence,
        'source_end_sequence':chosen[-1].sequence, 'original_span_seconds':original_span,
        'demo_span_seconds':due[-1], 'gap_cap_seconds':gap_cap_seconds,
        'gaps_capped':capped, 'source_sha256':hashlib.sha256(source.read_bytes()).hexdigest(),
        'first_event_ts':chosen[0].payload['event_ts'], 'last_event_ts':chosen[-1].payload['event_ts'],
        'rule':'shortest original span among contiguous N rows with valid timestamp boundaries; '
               'preserve raw rows/order; demo schedule caps long gaps only (0 means original timing)',
        'original_due_s':original, 'demo_due_s':due,
        'timestamp_fallback':'missing/backward timestamp uses preceding scheduled time; raw stays unchanged'}
    write_summary(folder/'selection.json', selection)
    return chosen, due, selection


def request_json(endpoint, path, payload=None, *, timeout=10, attempts=3):
    body = json.dumps(payload, allow_nan=False).encode('utf-8') if payload is not None else None
    last = None
    for attempt in range(attempts):
        request = Request(endpoint.rstrip('/')+path, data=body,
                          headers={'Content-Type':'application/json'} if body is not None else {})
        try:
            with urlopen(request, timeout=timeout) as response:
                return json.load(response)
        except HTTPError as error:
            detail = error.read().decode('utf-8', errors='replace')
            if error.code < 500:
                raise ValueError(f'HTTP {error.code}: {detail}') from error
            last = RuntimeError(f'HTTP {error.code}: {detail}')
        except (OSError, URLError, TimeoutError) as error:
            last = error
        if attempt+1 < attempts:
            time.sleep(.1*(attempt+1))
    raise RuntimeError(f'HTTP request failed after {attempts} attempts: {last}') from last


def run_replay(endpoint, input_path, output_root, *, count=100, gap_cap_seconds=.1, wait_seconds=120):
    if not math.isfinite(wait_seconds) or wait_seconds <= 0:
        raise ValueError('wait_seconds must be positive and finite')
    total_start = time.perf_counter()
    root, folder = Path(output_root), Path(output_root)/'output_replay'
    chosen, due, selection = prepare_segment(input_path, folder, count=count, gap_cap_seconds=gap_cap_seconds)
    deadline = time.monotonic()+wait_seconds
    while True:
        try:
            health = request_json(endpoint, '/health', timeout=2, attempts=1)
            break
        except Exception:
            if time.monotonic() >= deadline:
                raise RuntimeError('Inference endpoint did not become healthy in time')
            time.sleep(.2)
    if health['received']:
        raise ValueError('Endpoint already contains a run; restart inference for a fresh demo')
    run_id = health['run_id']
    print(f"HTTP replay: {count} original flows; original span {selection['original_span_seconds']:.3f}s, "
          f"demo span {due[-1]:.3f}s; gap cap={gap_cap_seconds}s", flush=True)
    origin = time.perf_counter()
    with (folder/'emissions.csv').open('w', encoding='utf-8', newline='') as handle:
        fields = ('sequence','original_source_sequence','session_id','scheduled_s','emitted_s',
                  'emission_lag_ms','http_ack_ms','admission_status')
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for sequence, (record, scheduled) in enumerate(zip(chosen,due), start=1):
            time.sleep(max(0, origin+scheduled-time.perf_counter()))
            emitted = time.perf_counter()-origin
            envelope = {'run_id':run_id, 'sequence':sequence, 'raw_flow':record.payload}
            # The same envelope is reused for retries; an ambiguous response must
            # not enqueue/score the flow a second time within this run.
            ack_start = time.perf_counter()
            ack = request_json(endpoint, '/sessions', envelope)
            writer.writerow({'sequence':sequence,'original_source_sequence':record.sequence,
                'session_id':record.payload.get('session_id'), 'scheduled_s':scheduled, 'emitted_s':emitted,
                'emission_lag_ms':max(0,emitted-scheduled)*1000,
                'http_ack_ms':(time.perf_counter()-ack_start)*1000, 'admission_status':ack['status']})
            handle.flush()
    sending_seconds = time.perf_counter()-origin
    request_json(endpoint, '/finish', {'run_id':run_id, 'expected':count})
    deadline = time.monotonic()+wait_seconds
    while True:
        state = request_json(endpoint, '/status')
        if state['status'] == 'failed':
            raise RuntimeError(state['error'])
        if state['status'] == 'completed':
            break
        if time.monotonic() >= deadline:
            raise TimeoutError('Worker did not finish within wait_seconds after input ended')
        time.sleep(.05)
    # Both containers mount the same output directory; server is the only writer
    # of predictions/timings and replay is the only writer of the final report.
    summary = json.loads((folder/'server_summary.json').read_text(encoding='utf-8'))
    summary['server_elapsed_seconds'] = summary['elapsed_seconds']
    summary.update(elapsed_seconds=time.perf_counter()-origin, logical_span_seconds=due[-1],
        original_span_seconds=selection['original_span_seconds'], selection=selection,
        clock='http', arrival_mode='capped_gap_demo' if gap_cap_seconds else 'original_event_time',
        input_path=str(input_path), total_execution_seconds=time.perf_counter()-total_start,
        sender_seconds=sending_seconds, endpoint=endpoint,
        clock_limitations='HTTP demo with two independent processes/containers. Long gaps are capped only on '
            'the send schedule; raw timestamps/features remain original. Server latency starts at HTTP '
            'admission, not at the source event; emissions.csv measures sender lateness and HTTP acknowledgements. '
            '202 means in-memory admission; retry deduplication is limited to this run, not crash recovery.')
    summary['audit'] = audit_outputs(folder/'replay_segment.csv', folder, summary['threshold'])
    write_summary(folder/'summary.json', summary)
    write_summary(folder/'audit.json', summary['audit'])
    write_summary(folder/'client_summary.json', {'run_id':run_id,'sent':count,'sender_seconds':sending_seconds,
        'total_execution_seconds':summary['total_execution_seconds'],'gap_cap_seconds':gap_cap_seconds,
        'original_span_seconds':selection['original_span_seconds'],'demo_span_seconds':due[-1],
        'server_completed':state,'audit_passed':summary['audit']['passed']})
    report(folder, summary)
    build_index(root)
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--endpoint', default='http://127.0.0.1:8080')
    parser.add_argument('--input', type=Path, default=Path('data/stream_sessions.csv'))
    parser.add_argument('--output-root', type=Path, default=Path('evaluation'))
    parser.add_argument('--count', type=int, default=100)
    parser.add_argument('--gap-cap-seconds', type=float, default=.1,
                        help='Cap long gaps in demo schedule; 0 preserves original gaps (may take hours)')
    parser.add_argument('--wait-seconds', type=float, default=120)
    args = parser.parse_args(argv)
    summary = run_replay(args.endpoint, args.input, args.output_root, count=args.count,
                         gap_cap_seconds=args.gap_cap_seconds, wait_seconds=args.wait_seconds)
    print(json.dumps({key:summary[key] for key in ('records','scored','errors','total_execution_seconds','audit')},ensure_ascii=False))
    print_completion(summary, args.output_root, 'output_replay')
    return 0 if summary['audit']['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
