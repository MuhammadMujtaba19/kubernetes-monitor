import re

_DURATION_COMPONENT_RE = re.compile(r"(\d+(?:\.\d+)?)(h|ms|µs|us|ns|m|s)")

_UNIT_SECONDS = {
    "h": 3600.0,
    "m": 60.0,
    "s": 1.0,
    "ms": 1e-3,
    "us": 1e-6,
    "µs": 1e-6,
    "ns": 1e-9,
}


def parse_go_duration(text):
    matches = _DURATION_COMPONENT_RE.findall(text)
    if not matches:
        raise ValueError(f"not a valid Go duration: {text!r}")
    total = 0.0
    for value, unit in matches:
        total += float(value) * _UNIT_SECONDS[unit]
    return total
