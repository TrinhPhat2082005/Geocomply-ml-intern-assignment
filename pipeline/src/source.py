"""Incremental CSV/JSONL replay; offsets are captured at record boundaries."""

from __future__ import annotations

import csv
import json
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class SourceRecord:
    sequence: int
    offset: int
    line: int
    payload: dict | None
    error: str | None = None
    raw_text: str | None = None


def source_identity(path: Path, file_format: str) -> dict:
    stat = path.stat()
    return {'path': str(path.resolve()), 'size': stat.st_size, 'mtime_ns': stat.st_mtime_ns, 'format': file_format}


def read_records(path: Path, file_format: str, *, offset: int = 0, sequence: int = 0, line: int = 0):
    with path.open('r', encoding='utf-8-sig', newline='') as source:
        if file_format == 'csv':
            csv.field_size_limit(1_000_000)
            captured = []
            def lines():
                while text := source.readline():
                    captured.append(text)
                    yield text
            reader = csv.DictReader(lines(), strict=True)
            fields = reader.fieldnames
            if not fields or len(set(fields)) != len(fields) or 'session_id' not in fields:
                raise ValueError('CSV header must contain unique columns and session_id')
            line_base = 0
            if offset:
                source.seek(offset)
                reader = csv.DictReader(lines(), fieldnames=fields, strict=True)
                line_base = line
            while True:
                captured.clear()
                try:
                    row = next(reader)
                except StopIteration:
                    break
                except csv.Error as error:
                    sequence += 1
                    yield SourceRecord(sequence, source.tell(), line_base + reader.line_num, None, f'CSV parse error: {error}', ''.join(captured))
                    continue
                sequence += 1
                if None in row:
                    yield SourceRecord(sequence, source.tell(), line_base + reader.line_num, row, 'CSV row has more values than header columns', ''.join(captured))
                else:
                    yield SourceRecord(sequence, source.tell(), line_base + reader.line_num, row)
        elif file_format == 'jsonl':
            if offset:
                source.seek(offset)
            while text := source.readline():
                sequence, line = sequence + 1, line + 1
                try:
                    def invalid_constant(value):
                        raise ValueError(f'Non-finite JSON constant: {value}')
                    payload = json.loads(text, parse_constant=invalid_constant)
                    if not isinstance(payload, dict):
                        raise ValueError('JSONL record must be an object')
                    yield SourceRecord(sequence, source.tell(), line, payload)
                except (json.JSONDecodeError, ValueError) as error:
                    yield SourceRecord(sequence, source.tell(), line, None, f'JSONL parse error: {error}', text)
        else:
            raise ValueError('Input format must be csv or jsonl')
