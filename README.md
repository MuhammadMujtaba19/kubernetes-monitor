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
