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
