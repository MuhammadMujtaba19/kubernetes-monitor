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


def test_run_monitor_logs_metrics_error_only_once(tmp_path):
    phases = iter(["Running", "Running", "Running", "Succeeded"])

    def get_phase():
        return next(phases)

    def get_metrics():
        raise RuntimeError("metrics-server unavailable")

    def open_log_lines():
        return iter([])

    metrics_writer = MetricsCsvWriter(str(tmp_path / "metrics.csv"))
    events_writer = EventsCsvWriter(str(tmp_path / "events.csv"))

    logged_messages = []

    result = run_monitor(
        get_phase=get_phase,
        get_metrics=get_metrics,
        open_log_lines=open_log_lines,
        metrics_writer=metrics_writer,
        events_writer=events_writer,
        sleep_fn=lambda seconds: None,
        log_error_fn=logged_messages.append,
    )
    metrics_writer.close()
    events_writer.close()

    assert len(logged_messages) == 1
    assert logged_messages[0] == "metrics error: metrics-server unavailable"
    assert result["cpu_stat"].as_dict() == {"min": None, "max": None, "avg": 0}
