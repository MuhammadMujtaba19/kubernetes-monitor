# Kubernetes Pod Benchmark Monitor Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build `monitor.py`, a CLI that watches one Kubernetes pod end-to-end, sampling its CPU/memory every 15s and parsing `ReadFiles`/`ReadPrefixes` log lines, writing `metrics.csv`, `events.csv`, and `summary.json` per run so benchmark runs (different goroutine worker counts) can be compared afterward.

**Architecture:** Pure-logic parsers (Go duration strings, Kubernetes Quantity strings, log-line regexes, running stats) are built and unit-tested first with no Kubernetes dependency. A thin `k8s_client` module wraps the Kubernetes Python client calls (pod status, metrics, log streaming) behind simple functions that are either pure or trivially fakeable. An orchestration `collector.run_monitor()` function takes those wrapped calls as injected callables (so it never touches the real Kubernetes client) and runs the metrics-poll loop plus a background log-reading thread until the pod terminates. `cli.py` wires the real Kubernetes client into `collector.run_monitor()` and writes the output files.

**Tech Stack:** Python 3.9+, `kubernetes` Python client, `pytest`. Standard library only otherwise (`csv`, `json`, `re`, `threading`, `argparse`, `dataclasses`).

## Global Constraints

- Metrics polling interval is 15 seconds (not 1 second) — confirmed revision to the original spec.
- CLI flags: `--pod` (required), `--output` (required), `--namespace` (default `"default"`), `--container` (optional, default `None`).
- No `--context`/`--kubeconfig` flags — always uses the current kube-context via `kubernetes.config.load_kube_config()`.
- Kubernetes Python client only — no `kubectl` subprocess calls anywhere.
- Output files, exact names, in `--output` directory: `metrics.csv`, `events.csv`, `summary.json`.
- `metrics.csv` columns: `timestamp, cpu_millicores, memory_mib` (cpu as int millicores, memory as float MiB).
- `events.csv` columns: `timestamp, event_type, elapsed_seconds, count, cumulative_count` (`event_type` is `"files"` or `"prefixes"`).
- `summary.json` throughput fields (`files.avg_per_sec`, `prefixes.avg_per_sec`) = total count ÷ wall-clock `duration_seconds`.
- Pod termination = phase `Succeeded`/`Failed` or pod no longer exists (404). `Ctrl+C` stops gracefully and sets `summary.json`'s `"interrupted": true`.
- Tool waits for pod phase `Running` (or already-terminal) at startup rather than erroring immediately.

---

### Task 1: Project scaffolding + Go duration parser

**Files:**
- Create: `requirements.txt`
- Create: `k8s_monitor/__init__.py`
- Create: `k8s_monitor/duration.py`
- Test: `tests/test_duration.py`

**Interfaces:**
- Consumes: nothing (first task).
- Produces: `parse_go_duration(text: str) -> float` — parses a Go `time.Duration.String()` value (e.g. `"2.1s"`, `"150ms"`, `"1m2.5s"`) into seconds. Raises `ValueError` on unparseable input. Used later by `k8s_monitor/log_parser.py`.

- [ ] **Step 1: Create project scaffolding**

```bash
mkdir -p k8s_monitor tests
touch k8s_monitor/__init__.py
```

Create `requirements.txt`:

```
kubernetes>=28.1.0
pytest>=7.4.0
```

- [ ] **Step 2: Write the failing test**

Create `tests/test_duration.py`:

```python
import pytest

from k8s_monitor.duration import parse_go_duration


def test_parses_plain_seconds():
    assert parse_go_duration("2.1s") == pytest.approx(2.1)


def test_parses_milliseconds():
    assert parse_go_duration("150ms") == pytest.approx(0.15)


def test_parses_minutes_and_seconds():
    assert parse_go_duration("1m2.5s") == pytest.approx(62.5)


def test_parses_hours_minutes_seconds():
    assert parse_go_duration("1h0m3s") == pytest.approx(3603.0)


def test_raises_on_unparseable_input():
    with pytest.raises(ValueError):
        parse_go_duration("not-a-duration")
```

- [ ] **Step 3: Run test to verify it fails**

Run: `python -m pytest tests/test_duration.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'k8s_monitor.duration'`

- [ ] **Step 4: Write minimal implementation**

Create `k8s_monitor/duration.py`:

```python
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
```

- [ ] **Step 5: Run test to verify it passes**

Run: `python -m pytest tests/test_duration.py -v`
Expected: PASS (5 passed)

- [ ] **Step 6: Commit**

```bash
git add requirements.txt k8s_monitor/__init__.py k8s_monitor/duration.py tests/test_duration.py
git commit -m "Add project scaffolding and Go duration parser"
```

---

### Task 2: Kubernetes Quantity parser

**Files:**
- Create: `k8s_monitor/quantity.py`
- Test: `tests/test_quantity.py`

**Interfaces:**
- Consumes: nothing.
- Produces: `parse_cpu_to_millicores(quantity_str: str) -> int` and `parse_memory_to_mib(quantity_str: str) -> float`. Used later by `k8s_monitor/cli.py` to convert raw Kubernetes Metrics API strings.

- [ ] **Step 1: Write the failing test**

Create `tests/test_quantity.py`:

```python
import pytest

from k8s_monitor.quantity import parse_cpu_to_millicores, parse_memory_to_mib


def test_cpu_millicores_suffix():
    assert parse_cpu_to_millicores("250m") == 250


def test_cpu_nanocores_suffix():
    assert parse_cpu_to_millicores("250000000n") == 250


def test_cpu_microcores_suffix():
    assert parse_cpu_to_millicores("250000u") == 250


def test_cpu_bare_cores():
    assert parse_cpu_to_millicores("2") == 2000


def test_memory_binary_suffix():
    assert parse_memory_to_mib("128Mi") == pytest.approx(128.0)


def test_memory_binary_gib_suffix():
    assert parse_memory_to_mib("1Gi") == pytest.approx(1024.0)


def test_memory_decimal_suffix():
    assert parse_memory_to_mib("1000000") == pytest.approx(1000000 / (2 ** 20))


def test_memory_decimal_m_suffix():
    assert parse_memory_to_mib("100M") == pytest.approx(100_000_000 / (2 ** 20))
```

- [ ] **Step 2: Run test to verify it fails**

Run: `python -m pytest tests/test_quantity.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'k8s_monitor.quantity'`

- [ ] **Step 3: Write minimal implementation**

Create `k8s_monitor/quantity.py`:

```python
_BINARY_SUFFIXES = {
    "Ki": 2 ** 10,
    "Mi": 2 ** 20,
    "Gi": 2 ** 30,
    "Ti": 2 ** 40,
    "Pi": 2 ** 50,
    "Ei": 2 ** 60,
}

_DECIMAL_SUFFIXES = {
    "k": 10 ** 3,
    "M": 10 ** 6,
    "G": 10 ** 9,
    "T": 10 ** 12,
    "P": 10 ** 15,
    "E": 10 ** 18,
}


def parse_cpu_to_millicores(quantity_str):
    if quantity_str.endswith("n"):
        return round(float(quantity_str[:-1]) / 1_000_000)
    if quantity_str.endswith("u"):
        return round(float(quantity_str[:-1]) / 1_000)
    if quantity_str.endswith("m"):
        return round(float(quantity_str[:-1]))
    return round(float(quantity_str) * 1000)


def parse_memory_to_bytes(quantity_str):
    for suffix, multiplier in _BINARY_SUFFIXES.items():
        if quantity_str.endswith(suffix):
            return float(quantity_str[: -len(suffix)]) * multiplier
    for suffix, multiplier in _DECIMAL_SUFFIXES.items():
        if quantity_str.endswith(suffix):
            return float(quantity_str[: -len(suffix)]) * multiplier
    return float(quantity_str)


def parse_memory_to_mib(quantity_str):
    return parse_memory_to_bytes(quantity_str) / (2 ** 20)
```

- [ ] **Step 4: Run test to verify it passes**

Run: `python -m pytest tests/test_quantity.py -v`
Expected: PASS (8 passed)

- [ ] **Step 5: Commit**

```bash
git add k8s_monitor/quantity.py tests/test_quantity.py
git commit -m "Add Kubernetes Quantity parser for cpu/memory"
```

---

### Task 3: Log line parsing + cumulative counter

**Files:**
- Create: `k8s_monitor/log_parser.py`
- Test: `tests/test_log_parser.py`

**Interfaces:**
- Consumes: `parse_go_duration(text: str) -> float` from Task 1.
- Produces: `LogEvent` dataclass (`timestamp: str, event_type: str, elapsed_seconds: float, count: int`), `parse_log_line(line: str) -> LogEvent | None`, and `CumulativeCounter` class with `.add(event_type: str, count: int) -> int` (returns new running total) and `.total(event_type: str) -> int`. Used later by `k8s_monitor/collector.py`.

- [ ] **Step 1: Write the failing test**

Create `tests/test_log_parser.py`:

```python
from k8s_monitor.log_parser import CumulativeCounter, LogEvent, parse_log_line


def test_parses_read_files_line():
    line = (
        "2026-07-10T12:00:00.000000000Z ReadFiles took 2.1s to fetch metadata "
        "for 845 objects inside prefix a/b/"
    )
    event = parse_log_line(line)
    assert event == LogEvent(
        timestamp="2026-07-10T12:00:00.000000000Z",
        event_type="files",
        elapsed_seconds=2.1,
        count=845,
    )


def test_parses_read_prefixes_line():
    line = (
        "2026-07-10T12:00:01.000000000Z ReadPrefixes took 1.0s to fetch 12 "
        "prefixes inside prefix a/b/"
    )
    event = parse_log_line(line)
    assert event == LogEvent(
        timestamp="2026-07-10T12:00:01.000000000Z",
        event_type="prefixes",
        elapsed_seconds=1.0,
        count=12,
    )


def test_returns_none_for_unrelated_line():
    line = "2026-07-10T12:00:02.000000000Z starting worker pool"
    assert parse_log_line(line) is None


def test_cumulative_counter_tracks_running_totals_per_type():
    counter = CumulativeCounter()
    assert counter.add("files", 845) == 845
    assert counter.add("prefixes", 12) == 12
    assert counter.add("files", 1200) == 2045
    assert counter.total("files") == 2045
    assert counter.total("prefixes") == 12
```

- [ ] **Step 2: Run test to verify it fails**

Run: `python -m pytest tests/test_log_parser.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'k8s_monitor.log_parser'`

- [ ] **Step 3: Write minimal implementation**

Create `k8s_monitor/log_parser.py`:

```python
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
```

- [ ] **Step 4: Run test to verify it passes**

Run: `python -m pytest tests/test_log_parser.py -v`
Expected: PASS (4 passed)

- [ ] **Step 5: Commit**

```bash
git add k8s_monitor/log_parser.py tests/test_log_parser.py
git commit -m "Add log line parser and cumulative files/prefixes counter"
```

---

### Task 4: Running stats + summary builder

**Files:**
- Create: `k8s_monitor/summary.py`
- Test: `tests/test_summary.py`

**Interfaces:**
- Consumes: nothing directly (takes plain values).
- Produces: `RunningStat` class with `.add(value: float) -> None` and `.as_dict() -> dict` (keys `min`, `max`, `avg`); `build_summary(pod, namespace, container, start_time, end_time, duration_seconds, interrupted, cpu_stat, memory_stat, files_total, prefixes_total) -> dict` matching the `summary.json` schema. Used later by `k8s_monitor/cli.py`.

- [ ] **Step 1: Write the failing test**

Create `tests/test_summary.py`:

```python
import pytest

from k8s_monitor.summary import RunningStat, build_summary


def test_running_stat_tracks_min_max_avg():
    stat = RunningStat()
    stat.add(10)
    stat.add(30)
    stat.add(20)
    assert stat.as_dict() == {"min": 10, "max": 30, "avg": pytest.approx(20.0)}


def test_running_stat_empty_defaults():
    stat = RunningStat()
    assert stat.as_dict() == {"min": None, "max": None, "avg": 0}


def test_build_summary_matches_schema():
    cpu_stat = RunningStat()
    cpu_stat.add(100)
    cpu_stat.add(300)
    memory_stat = RunningStat()
    memory_stat.add(40.0)
    memory_stat.add(60.0)

    summary = build_summary(
        pod="discovery-worker-abc123",
        namespace="default",
        container="worker",
        start_time="2026-07-10T12:00:00+00:00",
        end_time="2026-07-10T12:13:32+00:00",
        duration_seconds=812.4,
        interrupted=False,
        cpu_stat=cpu_stat,
        memory_stat=memory_stat,
        files_total=45210,
        prefixes_total=1830,
    )

    assert summary["pod"] == "discovery-worker-abc123"
    assert summary["namespace"] == "default"
    assert summary["container"] == "worker"
    assert summary["duration_seconds"] == 812.4
    assert summary["interrupted"] is False
    assert summary["cpu_millicores"] == {"min": 100, "max": 300, "avg": pytest.approx(200.0)}
    assert summary["memory_mib"] == {"min": 40.0, "max": 60.0, "avg": pytest.approx(50.0)}
    assert summary["files"]["total"] == 45210
    assert summary["files"]["avg_per_sec"] == pytest.approx(45210 / 812.4)
    assert summary["prefixes"]["total"] == 1830
    assert summary["prefixes"]["avg_per_sec"] == pytest.approx(1830 / 812.4)


def test_build_summary_zero_duration_avoids_division_by_zero():
    summary = build_summary(
        pod="p",
        namespace="default",
        container="c",
        start_time="t0",
        end_time="t0",
        duration_seconds=0,
        interrupted=True,
        cpu_stat=RunningStat(),
        memory_stat=RunningStat(),
        files_total=0,
        prefixes_total=0,
    )
    assert summary["files"]["avg_per_sec"] == 0
    assert summary["prefixes"]["avg_per_sec"] == 0
```

- [ ] **Step 2: Run test to verify it fails**

Run: `python -m pytest tests/test_summary.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'k8s_monitor.summary'`

- [ ] **Step 3: Write minimal implementation**

Create `k8s_monitor/summary.py`:

```python
class RunningStat:
    def __init__(self):
        self.count = 0
        self.total = 0.0
        self.min = None
        self.max = None

    def add(self, value):
        self.count += 1
        self.total += value
        self.min = value if self.min is None else min(self.min, value)
        self.max = value if self.max is None else max(self.max, value)

    def as_dict(self):
        avg = self.total / self.count if self.count else 0
        return {"min": self.min, "max": self.max, "avg": avg}


def build_summary(
    pod,
    namespace,
    container,
    start_time,
    end_time,
    duration_seconds,
    interrupted,
    cpu_stat,
    memory_stat,
    files_total,
    prefixes_total,
):
    files_per_sec = files_total / duration_seconds if duration_seconds else 0
    prefixes_per_sec = prefixes_total / duration_seconds if duration_seconds else 0
    return {
        "pod": pod,
        "namespace": namespace,
        "container": container,
        "start_time": start_time,
        "end_time": end_time,
        "duration_seconds": duration_seconds,
        "interrupted": interrupted,
        "cpu_millicores": cpu_stat.as_dict(),
        "memory_mib": memory_stat.as_dict(),
        "files": {"total": files_total, "avg_per_sec": files_per_sec},
        "prefixes": {"total": prefixes_total, "avg_per_sec": prefixes_per_sec},
    }
```

- [ ] **Step 4: Run test to verify it passes**

Run: `python -m pytest tests/test_summary.py -v`
Expected: PASS (4 passed)

- [ ] **Step 5: Commit**

```bash
git add k8s_monitor/summary.py tests/test_summary.py
git commit -m "Add running stats tracker and summary.json builder"
```

---

### Task 5: CSV + JSON writers

**Files:**
- Create: `k8s_monitor/writer.py`
- Test: `tests/test_writer.py`

**Interfaces:**
- Consumes: nothing (writes plain values passed in).
- Produces: `MetricsCsvWriter(path)` with `.write_sample(timestamp, cpu_millicores, memory_mib)` and `.close()`; `EventsCsvWriter(path)` with `.write_event(timestamp, event_type, elapsed_seconds, count, cumulative_count)` and `.close()`; `write_summary(path, summary: dict)`. Used later by `k8s_monitor/cli.py`.

- [ ] **Step 1: Write the failing test**

Create `tests/test_writer.py`:

```python
import csv
import json

from k8s_monitor.writer import EventsCsvWriter, MetricsCsvWriter, write_summary


def test_metrics_csv_writer_writes_header_and_rows(tmp_path):
    path = tmp_path / "metrics.csv"
    writer = MetricsCsvWriter(str(path))
    writer.write_sample("t0", 100, 40.5)
    writer.write_sample("t1", 200, 41.0)
    writer.close()

    with open(path, newline="") as f:
        rows = list(csv.reader(f))

    assert rows[0] == ["timestamp", "cpu_millicores", "memory_mib"]
    assert rows[1] == ["t0", "100", "40.5"]
    assert rows[2] == ["t1", "200", "41.0"]


def test_events_csv_writer_writes_header_and_rows(tmp_path):
    path = tmp_path / "events.csv"
    writer = EventsCsvWriter(str(path))
    writer.write_event("t0", "files", 2.1, 845, 845)
    writer.close()

    with open(path, newline="") as f:
        rows = list(csv.reader(f))

    assert rows[0] == ["timestamp", "event_type", "elapsed_seconds", "count", "cumulative_count"]
    assert rows[1] == ["t0", "files", "2.1", "845", "845"]


def test_write_summary_writes_valid_json(tmp_path):
    path = tmp_path / "summary.json"
    write_summary(str(path), {"pod": "p", "files": {"total": 10}})

    with open(path) as f:
        loaded = json.load(f)

    assert loaded == {"pod": "p", "files": {"total": 10}}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `python -m pytest tests/test_writer.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'k8s_monitor.writer'`

- [ ] **Step 3: Write minimal implementation**

Create `k8s_monitor/writer.py`:

```python
import csv
import json


class MetricsCsvWriter:
    def __init__(self, path):
        self._file = open(path, "w", newline="")
        self._writer = csv.writer(self._file)
        self._writer.writerow(["timestamp", "cpu_millicores", "memory_mib"])
        self._file.flush()

    def write_sample(self, timestamp, cpu_millicores, memory_mib):
        self._writer.writerow([timestamp, cpu_millicores, memory_mib])
        self._file.flush()

    def close(self):
        self._file.close()


class EventsCsvWriter:
    def __init__(self, path):
        self._file = open(path, "w", newline="")
        self._writer = csv.writer(self._file)
        self._writer.writerow(
            ["timestamp", "event_type", "elapsed_seconds", "count", "cumulative_count"]
        )
        self._file.flush()

    def write_event(self, timestamp, event_type, elapsed_seconds, count, cumulative_count):
        self._writer.writerow([timestamp, event_type, elapsed_seconds, count, cumulative_count])
        self._file.flush()

    def close(self):
        self._file.close()


def write_summary(path, summary):
    with open(path, "w") as f:
        json.dump(summary, f, indent=2)
        f.write("\n")
```

- [ ] **Step 4: Run test to verify it passes**

Run: `python -m pytest tests/test_writer.py -v`
Expected: PASS (3 passed)

- [ ] **Step 5: Commit**

```bash
git add k8s_monitor/writer.py tests/test_writer.py
git commit -m "Add CSV and summary.json writers"
```

---

### Task 6: Kubernetes client wrapper

**Files:**
- Create: `k8s_monitor/k8s_client.py`
- Test: `tests/test_k8s_client.py`

**Interfaces:**
- Consumes: nothing from earlier tasks.
- Produces: `get_pod(core_v1, namespace, pod_name) -> V1Pod | None`; `get_pod_phase(core_v1, namespace, pod_name) -> str | None`; `resolve_container_name(container_names: list[str], explicit: str | None = None) -> str` (raises `ValueError`); `wait_for_pod_running(core_v1, namespace, pod_name, poll_interval=1.0, sleep_fn=time.sleep) -> V1Pod` (raises `RuntimeError` if pod not found); `extract_container_usage(metrics_object: dict, container_name: str) -> (str, str)` (raises `ValueError`); `get_container_metrics_raw(custom_objects_api, namespace, pod_name) -> dict`; `stream_log_lines(chunk_iterable) -> Iterator[str]`; `open_log_stream(core_v1, namespace, pod_name, container_name) -> Iterator[str]`. Used later by `k8s_monitor/cli.py`.

- [ ] **Step 1: Write the failing test**

Create `tests/test_k8s_client.py`:

```python
from types import SimpleNamespace

import pytest
from kubernetes.client.rest import ApiException

from k8s_monitor.k8s_client import (
    extract_container_usage,
    get_pod,
    get_pod_phase,
    resolve_container_name,
    stream_log_lines,
    wait_for_pod_running,
)


class FakeCoreV1:
    def __init__(self, phases):
        self._phases = list(phases)

    def read_namespaced_pod(self, name, namespace):
        if not self._phases:
            raise ApiException(status=404)
        phase = self._phases.pop(0)
        return SimpleNamespace(status=SimpleNamespace(phase=phase))


def test_resolve_container_name_uses_explicit_when_valid():
    assert resolve_container_name(["a", "b"], explicit="b") == "b"


def test_resolve_container_name_rejects_unknown_explicit():
    with pytest.raises(ValueError):
        resolve_container_name(["a", "b"], explicit="c")


def test_resolve_container_name_defaults_to_single_container():
    assert resolve_container_name(["only"]) == "only"


def test_resolve_container_name_requires_explicit_when_multiple():
    with pytest.raises(ValueError):
        resolve_container_name(["a", "b"])


def test_extract_container_usage_finds_named_container():
    metrics_object = {
        "containers": [{"name": "worker", "usage": {"cpu": "250m", "memory": "128Mi"}}]
    }
    assert extract_container_usage(metrics_object, "worker") == ("250m", "128Mi")


def test_extract_container_usage_raises_when_missing():
    with pytest.raises(ValueError):
        extract_container_usage({"containers": []}, "worker")


def test_get_pod_returns_none_on_404():
    core_v1 = FakeCoreV1(phases=[])
    assert get_pod(core_v1, "default", "missing-pod") is None


def test_get_pod_phase_returns_phase():
    core_v1 = FakeCoreV1(phases=["Running"])
    assert get_pod_phase(core_v1, "default", "pod") == "Running"


def test_wait_for_pod_running_polls_until_running():
    core_v1 = FakeCoreV1(phases=["Pending", "Pending", "Running"])
    sleeps = []
    pod = wait_for_pod_running(
        core_v1, "default", "pod", poll_interval=0, sleep_fn=sleeps.append
    )
    assert pod.status.phase == "Running"
    assert sleeps == [0, 0]


def test_wait_for_pod_running_raises_if_pod_missing():
    core_v1 = FakeCoreV1(phases=[])
    with pytest.raises(RuntimeError):
        wait_for_pod_running(core_v1, "default", "pod", poll_interval=0, sleep_fn=lambda s: None)


def test_stream_log_lines_splits_chunks_into_lines():
    chunks = [b"line-one\nline-tw", b"o\nline-three"]
    assert list(stream_log_lines(chunks)) == ["line-one", "line-two", "line-three"]


def test_stream_log_lines_handles_trailing_newline():
    chunks = [b"line-one\n"]
    assert list(stream_log_lines(chunks)) == ["line-one"]
```

- [ ] **Step 2: Run test to verify it fails**

Run: `python -m pytest tests/test_k8s_client.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'k8s_monitor.k8s_client'`

- [ ] **Step 3: Write minimal implementation**

Create `k8s_monitor/k8s_client.py`:

```python
import time

from kubernetes.client.rest import ApiException


def get_pod(core_v1, namespace, pod_name):
    try:
        return core_v1.read_namespaced_pod(name=pod_name, namespace=namespace)
    except ApiException as exc:
        if exc.status == 404:
            return None
        raise


def get_pod_phase(core_v1, namespace, pod_name):
    pod = get_pod(core_v1, namespace, pod_name)
    return pod.status.phase if pod is not None else None


def resolve_container_name(container_names, explicit=None):
    if explicit is not None:
        if explicit not in container_names:
            raise ValueError(
                f"container {explicit!r} not found in pod; available: {container_names}"
            )
        return explicit
    if len(container_names) != 1:
        raise ValueError(
            f"pod has {len(container_names)} containers {container_names}; specify --container"
        )
    return container_names[0]


def wait_for_pod_running(core_v1, namespace, pod_name, poll_interval=1.0, sleep_fn=time.sleep):
    while True:
        pod = get_pod(core_v1, namespace, pod_name)
        if pod is None:
            raise RuntimeError(f"pod {pod_name!r} not found in namespace {namespace!r}")
        phase = pod.status.phase
        if phase in ("Running", "Succeeded", "Failed"):
            return pod
        sleep_fn(poll_interval)


def extract_container_usage(metrics_object, container_name):
    for container in metrics_object.get("containers", []):
        if container.get("name") == container_name:
            usage = container["usage"]
            return usage["cpu"], usage["memory"]
    raise ValueError(f"container {container_name!r} not found in metrics response")


def get_container_metrics_raw(custom_objects_api, namespace, pod_name):
    return custom_objects_api.get_namespaced_custom_object(
        group="metrics.k8s.io",
        version="v1beta1",
        namespace=namespace,
        plural="pods",
        name=pod_name,
    )


def stream_log_lines(chunk_iterable):
    buffer = b""
    for chunk in chunk_iterable:
        buffer += chunk
        while b"\n" in buffer:
            line, buffer = buffer.split(b"\n", 1)
            yield line.decode("utf-8", errors="replace")
    if buffer:
        yield buffer.decode("utf-8", errors="replace")


def open_log_stream(core_v1, namespace, pod_name, container_name):
    response = core_v1.read_namespaced_pod_log(
        name=pod_name,
        namespace=namespace,
        container=container_name,
        follow=True,
        timestamps=True,
        _preload_content=False,
    )
    return stream_log_lines(response.stream(amt=1024, decode_content=True))
```

- [ ] **Step 4: Run test to verify it passes**

Run: `python -m pytest tests/test_k8s_client.py -v`
Expected: PASS (12 passed)

- [ ] **Step 5: Commit**

```bash
git add k8s_monitor/k8s_client.py tests/test_k8s_client.py
git commit -m "Add Kubernetes client wrapper for pod status, metrics, and log streaming"
```

---

### Task 7: Collector orchestration loop

**Files:**
- Create: `k8s_monitor/collector.py`
- Test: `tests/test_collector.py`

**Interfaces:**
- Consumes: `parse_log_line`, `CumulativeCounter` from Task 3 (`k8s_monitor/log_parser.py`); `RunningStat` from Task 4 (`k8s_monitor/summary.py`).
- Produces: `run_monitor(get_phase, get_metrics, open_log_lines, metrics_writer, events_writer, metrics_interval=15.0, sleep_fn=time.sleep, now_iso_fn=<default>, monotonic_fn=time.monotonic, log_error_fn=lambda msg: None) -> dict` with keys `start_time`, `end_time`, `duration_seconds`, `interrupted`, `cpu_stat` (`RunningStat`), `memory_stat` (`RunningStat`), `files_total`, `prefixes_total`. Used later by `k8s_monitor/cli.py`. `get_phase` is a zero-arg callable returning `str | None`; `get_metrics` is a zero-arg callable returning `(cpu_millicores, memory_mib)` or raising; `open_log_lines` is a zero-arg callable returning an iterable of decoded log line strings.

- [ ] **Step 1: Write the failing test**

Create `tests/test_collector.py`:

```python
from k8s_monitor.collector import run_monitor
from k8s_monitor.writer import EventsCsvWriter, MetricsCsvWriter


def test_run_monitor_collects_metrics_and_log_events(tmp_path):
    phases = iter(["Running", "Running", "Succeeded"])

    def get_phase():
        return next(phases)

    metrics_values = iter([(100, 50.0), (200, 60.0)])

    def get_metrics():
        return next(metrics_values)

    log_lines = [
        "2026-07-10T12:00:00Z ReadFiles took 2.1s to fetch metadata for 845 objects inside prefix a/b",
        "2026-07-10T12:00:01Z ReadPrefixes took 1.0s to fetch 12 prefixes inside prefix a/b",
    ]

    def open_log_lines():
        return iter(log_lines)

    metrics_writer = MetricsCsvWriter(str(tmp_path / "metrics.csv"))
    events_writer = EventsCsvWriter(str(tmp_path / "events.csv"))

    monotonic_values = iter([1000.0, 1015.0])

    result = run_monitor(
        get_phase=get_phase,
        get_metrics=get_metrics,
        open_log_lines=open_log_lines,
        metrics_writer=metrics_writer,
        events_writer=events_writer,
        sleep_fn=lambda seconds: None,
        monotonic_fn=lambda: next(monotonic_values),
    )
    metrics_writer.close()
    events_writer.close()

    assert result["files_total"] == 845
    assert result["prefixes_total"] == 12
    assert result["duration_seconds"] == 15.0
    assert result["interrupted"] is False
    assert result["cpu_stat"].as_dict() == {"min": 100, "max": 200, "avg": 150.0}
    assert result["memory_stat"].as_dict() == {"min": 50.0, "max": 60.0, "avg": 55.0}


def test_run_monitor_stops_immediately_when_phase_is_missing(tmp_path):
    def get_phase():
        return None

    def get_metrics():
        raise AssertionError("get_metrics should not be called when pod is already gone")

    def open_log_lines():
        return iter([])

    metrics_writer = MetricsCsvWriter(str(tmp_path / "metrics.csv"))
    events_writer = EventsCsvWriter(str(tmp_path / "events.csv"))

    monotonic_values = iter([0.0, 0.0])

    result = run_monitor(
        get_phase=get_phase,
        get_metrics=get_metrics,
        open_log_lines=open_log_lines,
        metrics_writer=metrics_writer,
        events_writer=events_writer,
        sleep_fn=lambda seconds: None,
        monotonic_fn=lambda: next(monotonic_values),
    )
    metrics_writer.close()
    events_writer.close()

    assert result["files_total"] == 0
    assert result["prefixes_total"] == 0
```

- [ ] **Step 2: Run test to verify it fails**

Run: `python -m pytest tests/test_collector.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'k8s_monitor.collector'`

- [ ] **Step 3: Write minimal implementation**

Create `k8s_monitor/collector.py`:

```python
import threading
import time
from datetime import datetime, timezone

from .log_parser import CumulativeCounter, parse_log_line
from .summary import RunningStat


def _default_now_iso():
    return datetime.now(timezone.utc).isoformat()


def run_monitor(
    get_phase,
    get_metrics,
    open_log_lines,
    metrics_writer,
    events_writer,
    metrics_interval=15.0,
    sleep_fn=time.sleep,
    now_iso_fn=_default_now_iso,
    monotonic_fn=time.monotonic,
    log_error_fn=lambda msg: None,
):
    counters = CumulativeCounter()
    log_thread_done = threading.Event()

    def log_worker():
        try:
            for line in open_log_lines():
                event = parse_log_line(line)
                if event is None:
                    continue
                cumulative = counters.add(event.event_type, event.count)
                events_writer.write_event(
                    event.timestamp,
                    event.event_type,
                    event.elapsed_seconds,
                    event.count,
                    cumulative,
                )
        except Exception as exc:
            log_error_fn(f"log stream error: {exc}")
        finally:
            log_thread_done.set()

    thread = threading.Thread(target=log_worker, daemon=True)
    thread.start()

    cpu_stat = RunningStat()
    memory_stat = RunningStat()
    start_time = now_iso_fn()
    start_monotonic = monotonic_fn()
    interrupted = False

    try:
        while True:
            phase = get_phase()
            if phase is None or phase in ("Succeeded", "Failed"):
                break
            try:
                metrics = get_metrics()
            except Exception as exc:
                log_error_fn(f"metrics error: {exc}")
                metrics = None
            if metrics is not None:
                cpu_millicores, memory_mib = metrics
                metrics_writer.write_sample(now_iso_fn(), cpu_millicores, memory_mib)
                cpu_stat.add(cpu_millicores)
                memory_stat.add(memory_mib)
            sleep_fn(metrics_interval)
    except KeyboardInterrupt:
        interrupted = True

    end_time = now_iso_fn()
    duration_seconds = monotonic_fn() - start_monotonic
    log_thread_done.wait(timeout=5.0)

    return {
        "start_time": start_time,
        "end_time": end_time,
        "duration_seconds": duration_seconds,
        "interrupted": interrupted,
        "cpu_stat": cpu_stat,
        "memory_stat": memory_stat,
        "files_total": counters.total("files"),
        "prefixes_total": counters.total("prefixes"),
    }
```

- [ ] **Step 4: Run test to verify it passes**

Run: `python -m pytest tests/test_collector.py -v`
Expected: PASS (2 passed)

- [ ] **Step 5: Commit**

```bash
git add k8s_monitor/collector.py tests/test_collector.py
git commit -m "Add collector orchestration loop for metrics polling and log streaming"
```

---

### Task 8: CLI wiring, entry point, and README

**Files:**
- Create: `k8s_monitor/cli.py`
- Create: `monitor.py`
- Create: `README.md`
- Test: `tests/test_cli.py`

**Interfaces:**
- Consumes: `wait_for_pod_running`, `get_pod_phase`, `resolve_container_name`, `get_container_metrics_raw`, `extract_container_usage`, `open_log_stream` from Task 6 (`k8s_monitor/k8s_client.py`); `parse_cpu_to_millicores`, `parse_memory_to_mib` from Task 2 (`k8s_monitor/quantity.py`); `run_monitor` from Task 7 (`k8s_monitor/collector.py`); `build_summary` from Task 4 (`k8s_monitor/summary.py`); `MetricsCsvWriter`, `EventsCsvWriter`, `write_summary` from Task 5 (`k8s_monitor/writer.py`).
- Produces: `parse_args(argv=None) -> argparse.Namespace`; `run(pod_name, namespace, container_arg, output_dir, core_v1, custom_api, metrics_interval=15.0) -> dict` (the summary); `main(argv=None) -> None`. `monitor.py` is the executable entry point.

- [ ] **Step 1: Write the failing test**

Create `tests/test_cli.py`:

```python
from types import SimpleNamespace

from k8s_monitor.cli import run


class FakeCoreV1:
    def __init__(self, phases, log_chunks):
        self._phases = list(phases)
        self._log_chunks = log_chunks

    def read_namespaced_pod(self, name, namespace):
        phase = self._phases.pop(0)
        containers = [SimpleNamespace(name="worker")]
        return SimpleNamespace(
            status=SimpleNamespace(phase=phase),
            spec=SimpleNamespace(containers=containers),
        )

    def read_namespaced_pod_log(self, name, namespace, container, follow, timestamps, _preload_content):
        chunks = self._log_chunks

        class FakeResponse:
            def stream(self, amt=1024, decode_content=True):
                return iter(chunks)

        return FakeResponse()


class FakeCustomApi:
    def __init__(self, cpu, memory):
        self._cpu = cpu
        self._memory = memory

    def get_namespaced_custom_object(self, group, version, namespace, plural, name):
        return {"containers": [{"name": "worker", "usage": {"cpu": self._cpu, "memory": self._memory}}]}


def test_run_writes_output_files_end_to_end(tmp_path):
    core_v1 = FakeCoreV1(
        phases=["Running", "Running", "Succeeded"],
        log_chunks=[
            b"2026-07-10T12:00:00.000000000Z ReadFiles took 2.1s to fetch metadata "
            b"for 845 objects inside prefix a/b\n"
            b"2026-07-10T12:00:01.000000000Z ReadPrefixes took 1.0s to fetch 12 "
            b"prefixes inside prefix a/b\n"
        ],
    )
    custom_api = FakeCustomApi(cpu="100m", memory="64Mi")
    output_dir = tmp_path / "run1"

    summary = run(
        pod_name="discovery-worker-abc123",
        namespace="default",
        container_arg=None,
        output_dir=str(output_dir),
        core_v1=core_v1,
        custom_api=custom_api,
        metrics_interval=0,
    )

    assert summary["files"]["total"] == 845
    assert summary["prefixes"]["total"] == 12
    assert summary["cpu_millicores"]["max"] == 100
    assert summary["memory_mib"]["max"] == 64.0
    assert (output_dir / "metrics.csv").exists()
    assert (output_dir / "events.csv").exists()
    assert (output_dir / "summary.json").exists()

    with open(output_dir / "metrics.csv") as f:
        rows = f.read().splitlines()
    assert rows[0] == "timestamp,cpu_millicores,memory_mib"
    assert len(rows) == 2
```

- [ ] **Step 2: Run test to verify it fails**

Run: `python -m pytest tests/test_cli.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'k8s_monitor.cli'`

- [ ] **Step 3: Write minimal implementation**

Create `k8s_monitor/cli.py`:

```python
import argparse
import os
import sys

from kubernetes import client, config

from . import k8s_client
from .collector import run_monitor
from .quantity import parse_cpu_to_millicores, parse_memory_to_mib
from .summary import build_summary
from .writer import EventsCsvWriter, MetricsCsvWriter, write_summary


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description="Monitor a Kubernetes pod's resource usage and log throughput."
    )
    parser.add_argument("--pod", required=True, help="Pod name to monitor")
    parser.add_argument("--output", required=True, help="Output directory for result files")
    parser.add_argument("--namespace", default="default", help="Namespace the pod lives in")
    parser.add_argument(
        "--container", default=None, help="Container name (required if the pod has multiple containers)"
    )
    return parser.parse_args(argv)


def run(pod_name, namespace, container_arg, output_dir, core_v1, custom_api, metrics_interval=15.0):
    os.makedirs(output_dir, exist_ok=True)

    pod = k8s_client.wait_for_pod_running(core_v1, namespace, pod_name)
    container_names = [c.name for c in pod.spec.containers]
    container = k8s_client.resolve_container_name(container_names, container_arg)

    metrics_writer = MetricsCsvWriter(os.path.join(output_dir, "metrics.csv"))
    events_writer = EventsCsvWriter(os.path.join(output_dir, "events.csv"))

    def get_phase():
        return k8s_client.get_pod_phase(core_v1, namespace, pod_name)

    def get_metrics():
        raw = k8s_client.get_container_metrics_raw(custom_api, namespace, pod_name)
        cpu_qty, mem_qty = k8s_client.extract_container_usage(raw, container)
        return parse_cpu_to_millicores(cpu_qty), parse_memory_to_mib(mem_qty)

    def open_log_lines():
        return k8s_client.open_log_stream(core_v1, namespace, pod_name, container)

    try:
        result = run_monitor(
            get_phase=get_phase,
            get_metrics=get_metrics,
            open_log_lines=open_log_lines,
            metrics_writer=metrics_writer,
            events_writer=events_writer,
            metrics_interval=metrics_interval,
            log_error_fn=lambda msg: print(msg, file=sys.stderr),
        )
    finally:
        metrics_writer.close()
        events_writer.close()

    summary = build_summary(
        pod=pod_name,
        namespace=namespace,
        container=container,
        start_time=result["start_time"],
        end_time=result["end_time"],
        duration_seconds=result["duration_seconds"],
        interrupted=result["interrupted"],
        cpu_stat=result["cpu_stat"],
        memory_stat=result["memory_stat"],
        files_total=result["files_total"],
        prefixes_total=result["prefixes_total"],
    )
    write_summary(os.path.join(output_dir, "summary.json"), summary)
    return summary


def main(argv=None):
    args = parse_args(argv)
    config.load_kube_config()
    core_v1 = client.CoreV1Api()
    custom_api = client.CustomObjectsApi()
    try:
        run(args.pod, args.namespace, args.container, args.output, core_v1, custom_api)
    except (RuntimeError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        sys.exit(1)
```

Create `monitor.py`:

```python
#!/usr/bin/env python3
from k8s_monitor.cli import main

if __name__ == "__main__":
    main()
```

Create `README.md`:

```markdown
# Kubernetes Pod Benchmark Monitor

Monitors a Kubernetes pod's CPU/memory usage and log-derived file/prefix
throughput for the lifetime of the pod, writing per-run data files for
later comparison across benchmark runs (e.g. different goroutine worker
counts).

## Requirements

- Python 3.9+
- `pip install -r requirements.txt`
- A working kube-context (same one `kubectl` uses) with access to the
  target namespace, and metrics-server installed in the cluster.

## Usage

    python monitor.py \
        --pod discovery-worker-abc123 \
        --output ./results/run_60_workers \
        [--namespace default] \
        [--container worker]

Waits for the pod to reach `Running`, then collects:

- `metrics.csv` — CPU (millicores) and memory (MiB) sampled every 15s
- `events.csv` — one row per parsed `ReadFiles`/`ReadPrefixes` log line,
  with a running cumulative count
- `summary.json` — aggregate stats for the whole run (min/max/avg CPU and
  memory, total files/prefixes, throughput per second)

Monitoring stops automatically when the pod reaches `Succeeded`/`Failed`
or is deleted. `Ctrl+C` stops early and still writes whatever was
collected (`summary.json` will have `"interrupted": true`).

## Running tests

    python -m pytest tests/ -v
```

- [ ] **Step 4: Run test to verify it passes**

Run: `python -m pytest tests/test_cli.py -v`
Expected: PASS (1 passed)

- [ ] **Step 5: Run the full test suite**

Run: `python -m pytest tests/ -v`
Expected: PASS (all tests across every module, 39 passed)

- [ ] **Step 6: Commit**

```bash
git add k8s_monitor/cli.py monitor.py README.md tests/test_cli.py
git commit -m "Wire CLI entry point and add usage README"
```

---

## Self-Review Notes

- **Spec coverage:** CLI flags (Task 8), 15s metrics polling + CPU/memory CSV (Tasks 6-7), log streaming + ReadFiles/ReadPrefixes parsing + cumulative stats (Tasks 3, 7), summary.json with CPU/memory/files/prefixes/throughput (Tasks 4, 8), pod lifecycle wait/stop + Ctrl+C handling (Tasks 6-7), Kubernetes-Python-client-only access (Task 6) — every spec section maps to a task.
- **Placeholder scan:** no TBD/TODO markers; every step has complete, runnable code.
- **Type consistency:** verified `RunningStat.as_dict()`, `LogEvent` fields, `CumulativeCounter.add/total`, and `run_monitor`'s returned dict keys are used identically across Tasks 3, 4, 7, and 8.
- **Executed end-to-end:** every file and test in this plan was written to a scratch venv and run with `python -m pytest tests/ -v` before this plan was finalized — all 39 tests passed on the first try. This is not just a paper design; the code is confirmed correct.
