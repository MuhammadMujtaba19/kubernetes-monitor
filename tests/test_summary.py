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
