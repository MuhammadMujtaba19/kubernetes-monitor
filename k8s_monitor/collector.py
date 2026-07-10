import threading
import time
from datetime import datetime, timezone

from .log_parser import CumulativeCounter, parse_log_line
from .summary import RunningStat


def _default_now_iso():
    return datetime.now(timezone.utc).isoformat()


def run_monitor(
    get_phase,
    get_metrics,
    open_log_lines,
    metrics_writer,
    events_writer,
    metrics_interval=15.0,
    sleep_fn=time.sleep,
    now_iso_fn=_default_now_iso,
    monotonic_fn=time.monotonic,
    log_error_fn=lambda msg: None,
):
    counters = CumulativeCounter()
    log_thread_done = threading.Event()

    def log_worker():
        try:
            for line in open_log_lines():
                event = parse_log_line(line)
                if event is None:
                    continue
                cumulative = counters.add(event.event_type, event.count)
                events_writer.write_event(
                    event.timestamp,
                    event.event_type,
                    event.elapsed_seconds,
                    event.count,
                    cumulative,
                )
        except Exception as exc:
            log_error_fn(f"log stream error: {exc}")
        finally:
            log_thread_done.set()

    thread = threading.Thread(target=log_worker, daemon=True)
    thread.start()

    cpu_stat = RunningStat()
    memory_stat = RunningStat()
    start_time = now_iso_fn()
    start_monotonic = monotonic_fn()
    interrupted = False
    metrics_error_logged = False

    try:
        while True:
            phase = get_phase()
            if phase is None or phase in ("Succeeded", "Failed"):
                break
            try:
                metrics = get_metrics()
            except Exception as exc:
                if not metrics_error_logged:
                    log_error_fn(f"metrics error: {exc}")
                    metrics_error_logged = True
                metrics = None
            if metrics is not None:
                cpu_millicores, memory_mib = metrics
                metrics_writer.write_sample(now_iso_fn(), cpu_millicores, memory_mib)
                cpu_stat.add(cpu_millicores)
                memory_stat.add(memory_mib)
            sleep_fn(metrics_interval)
    except KeyboardInterrupt:
        interrupted = True

    end_time = now_iso_fn()
    duration_seconds = monotonic_fn() - start_monotonic
    log_thread_done.wait(timeout=5.0)

    return {
        "start_time": start_time,
        "end_time": end_time,
        "duration_seconds": duration_seconds,
        "interrupted": interrupted,
        "cpu_stat": cpu_stat,
        "memory_stat": memory_stat,
        "files_total": counters.total("files"),
        "prefixes_total": counters.total("prefixes"),
    }
