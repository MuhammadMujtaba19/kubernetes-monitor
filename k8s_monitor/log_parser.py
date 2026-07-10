import re
from dataclasses import dataclass

from .duration import parse_go_duration

_LINE_RE = re.compile(r"^(?P<timestamp>\S+)\s+(?P<message>.*)$")
_READ_FILES_RE = re.compile(
    r"ReadFiles took (?P<duration>\S+) to fetch metadata for (?P<count>\d+) objects inside prefix"
)
_READ_PREFIXES_RE = re.compile(
    r"ReadPrefixes took (?P<duration>\S+) to fetch (?P<count>\d+) prefixes inside prefix"
)


@dataclass
class LogEvent:
    timestamp: str
    event_type: str
    elapsed_seconds: float
    count: int


def parse_log_line(line):
    match = _LINE_RE.match(line)
    if not match:
        return None
    timestamp, message = match.group("timestamp"), match.group("message")

    files_match = _READ_FILES_RE.search(message)
    if files_match:
        return LogEvent(
            timestamp=timestamp,
            event_type="files",
            elapsed_seconds=parse_go_duration(files_match.group("duration")),
            count=int(files_match.group("count")),
        )

    prefixes_match = _READ_PREFIXES_RE.search(message)
    if prefixes_match:
        return LogEvent(
            timestamp=timestamp,
            event_type="prefixes",
            elapsed_seconds=parse_go_duration(prefixes_match.group("duration")),
            count=int(prefixes_match.group("count")),
        )

    return None


class CumulativeCounter:
    def __init__(self):
        self._totals = {"files": 0, "prefixes": 0}

    def add(self, event_type, count):
        self._totals[event_type] += count
        return self._totals[event_type]

    def total(self, event_type):
        return self._totals[event_type]
