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
