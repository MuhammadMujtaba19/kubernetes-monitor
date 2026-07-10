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
