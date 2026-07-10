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
