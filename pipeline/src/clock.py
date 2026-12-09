"""Event-time schedule shared by real replay and discrete-event tests."""

from datetime import datetime, timezone


class EventSchedule:
    def __init__(self):
        self.origin = None
        self.previous = 0.0
        self.invalid_timestamps = 0
        self.backward_timestamps = 0

    def due(self, record):
        value = (record.payload or {}).get('event_ts')
        try:
            stamp = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=timezone.utc)
        except (ValueError, TypeError, OverflowError, OSError):
            self.invalid_timestamps += 1
            return self.previous
        if self.origin is None:
            self.origin = stamp
        due = (stamp - self.origin).total_seconds()
        if due < self.previous:
            self.backward_timestamps += 1
            due = self.previous
        self.previous = due
        return due
