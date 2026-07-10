# Kubernetes Pod Benchmark Monitor — Design

**Date:** 2026-07-10
**Status:** Approved

## Purpose

A Python CLI utility that monitors a single Kubernetes pod's resource usage
(CPU/memory) and simultaneously parses its logs for `ReadFiles`/`ReadPrefixes`
performance lines, so that benchmark runs with different goroutine worker
counts (e.g. 60, 120, 200, 400) can be compared afterward on:

- CPU utilization
- Memory utilization
- Total files processed / files-per-second
- Total prefixes processed / prefixes-per-second

The tool watches one pod from (roughly) when it starts running until it
terminates, and writes per-run data files to an output directory. Comparing
multiple runs against each other is explicitly **out of scope** for this
tool — it produces the raw comparable data; comparison happens externally
(spreadsheet/notebook/etc).

## CLI Interface

```
python monitor.py \
    --pod discovery-worker-abc123 \
    --output ./results/run_60_workers \
    [--namespace default] \
    [--container <name>]
```

- `--pod` (required): pod name to monitor.
- `--output` (required): directory to write output files into. Created if
  it doesn't exist. Existing files in it are overwritten.
- `--namespace` (optional, default `default`): namespace the pod lives in.
  Uses the current kube-context from `~/.kube/config` (no `--context`/
  `--kubeconfig` flags — same context your `kubectl` is already pointed at).
- `--container` (optional): container name to target. If omitted, defaults
  to the pod's only container (error if the pod has multiple containers and
  none is specified).

## Architecture

Two concurrent loops share a stop signal (`threading.Event`) and both use
the **Kubernetes Python client** (`kubernetes` package) exclusively — no
`kubectl` subprocess calls.

```
main thread                          background thread
------------                         ------------------
wait for pod Running  ------------>  (started once pod is Running)
  |                                   open read_namespaced_pod_log(
  v                                     follow=True, timestamps=True,
loop every 1s:                          _preload_content=False)
  - get pod phase                     loop: read next line
  - if terminated/missing:              - parse timestamp prefix
      set stop event, break             - match ReadFiles/ReadPrefixes regex
  - query metrics.k8s.io                - update cumulative counters
    for container                       - append row to events.csv (flush)
  - parse cpu/mem quantity            when stream closes (pod gone): return
  - append row to metrics.csv (flush)
  - update running min/max/sum
join background thread (timeout)
compute + write summary.json
```

### Startup

Poll pod phase (`CoreV1Api.read_namespaced_pod_status`) until it's
`Running`, so the tool can be launched immediately after `kubectl apply`/
`kubectl run` without racing pod scheduling/image pull. No fixed timeout is
enforced — pending forever is a signal something's wrong upstream, and
Ctrl+C is always available.

### Shutdown

The main loop's stop condition is: pod phase is `Succeeded` or `Failed`, or
the pod API returns 404 (deleted). The log-reading thread's natural stop
condition is the log stream closing, which Kubernetes does automatically
when the container terminates (with `follow=True`). After the main loop
exits, it joins the log thread with a short timeout (a few seconds) in case
the stream takes a moment to close, then proceeds to write the summary
regardless.

`Ctrl+C` (`KeyboardInterrupt`) in the main loop sets the stop event, breaks
out, and proceeds through the same shutdown path — `summary.json` gets
`"interrupted": true` and reflects whatever was collected up to that point.

### Error handling

- Transient errors from the metrics API (e.g. `ApiException` because
  metrics aren't published yet for a very fresh pod) are logged to stderr
  and that sample is skipped — not fatal.
- A pod with zero or multiple containers and no explicit `--container`
  raises a clear error before any monitoring starts.
- If metrics-server is not installed/reachable, the metrics loop reports a
  clear one-time error and continues log-only monitoring (CPU/memory rows
  simply won't be written), rather than crashing the whole run.

## Parsing details

### Timestamps

Every log line's timestamp comes from the kubelet's own log timestamp
prefix (requested via `timestamps=True` on the log stream), not parsed out
of the application's log text. This guarantees a usable timestamp
regardless of whether/how the app itself logs timestamps.

### Elapsed-time parsing (Go duration strings)

`ReadFiles`/`ReadPrefixes` lines report elapsed time in Go's
`time.Duration.String()` format (e.g. `2.1s`, `150ms`, `1m2.5s`,
`1h0m3s`). A small parser converts these to float seconds by summing
matched `(number)(unit)` components for units `h`, `m`, `s`, `ms`, `µs`/`us`,
`ns`.

### Log line patterns

```
ReadFiles took <duration> to fetch metadata for <N> objects inside prefix ...
ReadPrefixes took <duration> to fetch <N> prefixes inside prefix ...
```

Two regexes extract `<duration>` and `<N>` from each pattern. Lines
matching neither are ignored (not an error — pods will log plenty of other
things).

### Kubernetes Quantity parsing (CPU/memory)

Kubernetes API values are `Quantity` strings, not plain numbers. Values are
converted using a generic suffix-aware parser (not special-cased to just
the formats seen in one cluster):

- **CPU → millicores (int)**: handles suffixes `n` (nano), `u`/`µ` (micro),
  `m` (milli), or no suffix (whole cores → ×1000).
- **Memory → MiB (float)**: handles binary suffixes `Ki/Mi/Gi/Ti/Pi/Ei` and
  decimal suffixes `k/M/G/T/P/E`, or a bare byte count.

## Output files (per run directory)

### `metrics.csv`

| column | type | meaning |
|---|---|---|
| `timestamp` | ISO 8601 | sample time |
| `cpu_millicores` | int | container CPU usage |
| `memory_mib` | float | container memory usage |

One row per second while the pod runs (subject to metrics-server's own
refresh interval — consecutive rows may repeat the same underlying value if
metrics-server hasn't refreshed yet; this is a known limitation of the
Metrics API's resolution, not a bug in this tool).

### `events.csv`

| column | type | meaning |
|---|---|---|
| `timestamp` | ISO 8601 | log line time (kubelet timestamp) |
| `event_type` | `files` \| `prefixes` | which pattern matched |
| `elapsed_seconds` | float | elapsed time reported in the log line |
| `count` | int | objects/prefixes reported in that line |
| `cumulative_count` | int | running total for that event type up to and including this row |

### `summary.json`

One aggregate record for the whole run:

```json
{
  "pod": "discovery-worker-abc123",
  "namespace": "default",
  "container": "worker",
  "start_time": "2026-07-10T12:00:00Z",
  "end_time": "2026-07-10T12:13:32Z",
  "duration_seconds": 812.4,
  "interrupted": false,
  "cpu_millicores": {"min": 12, "max": 980, "avg": 512.3},
  "memory_mib": {"min": 40.1, "max": 512.7, "avg": 300.2},
  "files": {"total": 45210, "avg_per_sec": 55.6},
  "prefixes": {"total": 1830, "avg_per_sec": 2.25}
}
```

`avg_per_sec` for files/prefixes = total count ÷ `duration_seconds` (wall
clock), which is the number that matters for comparing goroutine counts.

## Testing strategy

Pure-logic units get plain unit tests (no cluster/mocking needed):

- Go duration string → seconds parser
- Kubernetes Quantity → millicores / MiB parser
- `ReadFiles`/`ReadPrefixes` line matcher
- Cumulative stats aggregator (running min/max/avg, running totals)
- Summary record construction from collected samples/events

The orchestration loop (start/stop lifecycle, CSV writing, thread
coordination) gets tests with the Kubernetes client mocked — simulate pod
phase transitions (`Pending` → `Running` → `Succeeded`) and a fake log
stream, and assert the right rows land in the output files and the loop
exits.

## Explicitly out of scope

- Built-in cross-run comparison or plotting (`compare` subcommand) — this
  tool only produces per-run data files.
- `kubectl` subprocess fallback — Kubernetes Python client only.
- Live TUI/progress display during a run.
- Monitoring multiple pods in a single invocation.
- `--context`/`--kubeconfig` flags — uses the current kube-context.
