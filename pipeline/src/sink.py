"""Thread-safe JSONL commits and a contiguous, crash-recoverable checkpoint."""

from __future__ import annotations

import json
import os
import tempfile
import threading
import time
from pathlib import Path


class JsonlSink:
    def __init__(self, output: Path, errors: Path, checkpoint: Path | None,
                 identity: dict, *, resume: bool = False):
        self.output_path, self.error_path = output, errors
        self.checkpoint, self.identity = checkpoint, identity
        self.lock = threading.RLock()
        self.state = {'sequence': 0, 'offset': 0, 'line': 0, 'output_bytes': 0, 'error_bytes': 0,
                      'records': 0, 'scored': 0, 'errors': 0}
        # Completed intervals beyond the contiguous prefix. Adjacent rejections
        # collapse to one interval rather than growing for every rejected flow.
        self.pending = []
        if resume:
            if checkpoint is None or not checkpoint.exists():
                raise ValueError('--resume requires an existing checkpoint')
            saved = json.loads(checkpoint.read_text(encoding='utf-8'))
            if saved.get('schema_version') != 2 or saved.get('identity') != identity:
                raise ValueError('Checkpoint does not match input, model/config, output paths or schema')
            self.state, self.pending = saved['state'], saved['pending']
            if any(type(v) is not int or v < 0 for v in self.state.values()):
                raise ValueError('Invalid checkpoint counters/offsets')
            previous = self.state['sequence'] + 1
            for first, last, offset, line in self.pending:
                if not all(type(v) is int and v >= 0 for v in (first, last, offset, line)) or first <= previous or last < first:
                    raise ValueError('Invalid checkpoint intervals')
                previous = last + 1
            completed = self.state['sequence'] + sum(b - a + 1 for a, b, _, _ in self.pending)
            if completed != self.state['records'] or self.state['scored'] + self.state['errors'] != completed:
                raise ValueError('Invalid checkpoint accounting')
        self.output = self._open(output, 'output_bytes', resume)
        try:
            self.errors = self._open(errors, 'error_bytes', resume)
        except Exception:
            self.output.close()
            raise

    def _open(self, path, key, resume):
        path.parent.mkdir(parents=True, exist_ok=True)
        if resume:
            committed = self.state[key]
            if not path.exists() or path.stat().st_size < committed:
                raise ValueError(f'Output is shorter than checkpoint: {path}')
            handle = path.open('r+b')
            handle.truncate(committed)
            handle.seek(committed)
            return handle
        return path.open('wb')

    def is_completed(self, sequence):
        with self.lock:
            return sequence <= self.state['sequence'] or any(a <= sequence <= b for a, b, _, _ in self.pending)

    def commit(self, records: list[dict], source_record):
        if len(records) != 1:
            raise ValueError('Exactly one source record per commit')
        with self.lock:
            if self.is_completed(source_record.sequence):
                raise ValueError('Source sequence already committed')
            result = records[0]
            handle = self.output if result['status'] == 'ok' else self.errors
            handle.write((json.dumps(result, ensure_ascii=False, allow_nan=False, separators=(',', ':')) + '\n').encode('utf-8'))
            handle.flush()
            if self.checkpoint is not None:
                os.fsync(handle.fileno())
            self.pending.append([source_record.sequence, source_record.sequence, source_record.offset, source_record.line])
            merged = []
            for interval in sorted(self.pending):
                if merged and merged[-1][1] + 1 == interval[0]:
                    merged[-1][1:] = interval[1:]
                else:
                    merged.append(interval)
            self.pending = merged
            if self.pending[0][0] == self.state['sequence'] + 1:
                _, last, offset, line = self.pending.pop(0)
                self.state.update(sequence=last, offset=offset, line=line)
            self.state.update(output_bytes=self.output.tell(), error_bytes=self.errors.tell())
            self.state['records'] += 1
            self.state['scored' if result['status'] == 'ok' else 'errors'] += 1
            if self.checkpoint is not None:
                self._save()

    def _save(self):
        self.checkpoint.parent.mkdir(parents=True, exist_ok=True)
        temp_path = None
        try:
            with tempfile.NamedTemporaryFile('w', encoding='utf-8', dir=self.checkpoint.parent,
                    prefix=self.checkpoint.name + '.', suffix='.tmp', delete=False) as target:
                temp_path = Path(target.name)
                json.dump({'schema_version': 2, 'identity': self.identity,
                           'state': self.state, 'pending': self.pending}, target, allow_nan=False)
                target.flush()
                os.fsync(target.fileno())
            # Windows indexers/antivirus may briefly hold the destination open.
            # Retry only this transient sharing/access error, with a hard bound.
            for attempt in range(8):
                try:
                    os.replace(temp_path, self.checkpoint)
                    break
                except PermissionError:
                    if os.name != 'nt' or attempt == 7:
                        raise
                    time.sleep(.01 * (attempt + 1))
        finally:
            if temp_path is not None:
                temp_path.unlink(missing_ok=True)

    def close(self):
        self.output.close()
        self.errors.close()
