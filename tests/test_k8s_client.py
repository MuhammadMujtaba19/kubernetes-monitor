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
