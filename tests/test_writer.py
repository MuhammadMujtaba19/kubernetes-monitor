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
