import argparse
import os
import sys

from kubernetes import client, config
from kubernetes.client.rest import ApiException
from kubernetes.config import ConfigException

from . import k8s_client
from .collector import run_monitor
from .quantity import parse_cpu_to_millicores, parse_memory_to_mib
from .summary import build_summary
from .writer import EventsCsvWriter, MetricsCsvWriter, write_summary


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description="Monitor a Kubernetes pod's resource usage and log throughput."
    )
    parser.add_argument("--pod", required=True, help="Pod name to monitor")
    parser.add_argument("--output", required=True, help="Output directory for result files")
    parser.add_argument("--namespace", default="default", help="Namespace the pod lives in")
    parser.add_argument(
        "--container", default=None, help="Container name (required if the pod has multiple containers)"
    )
    return parser.parse_args(argv)


def run(pod_name, namespace, container_arg, output_dir, core_v1, custom_api, metrics_interval=15.0):
    os.makedirs(output_dir, exist_ok=True)

    pod = k8s_client.wait_for_pod_running(core_v1, namespace, pod_name)
    container_names = [c.name for c in pod.spec.containers]
    container = k8s_client.resolve_container_name(container_names, container_arg)

    metrics_writer = MetricsCsvWriter(os.path.join(output_dir, "metrics.csv"))
    events_writer = EventsCsvWriter(os.path.join(output_dir, "events.csv"))

    def get_phase():
        return k8s_client.get_pod_phase(core_v1, namespace, pod_name)

    def get_metrics():
        raw = k8s_client.get_container_metrics_raw(custom_api, namespace, pod_name)
        cpu_qty, mem_qty = k8s_client.extract_container_usage(raw, container)
        return parse_cpu_to_millicores(cpu_qty), parse_memory_to_mib(mem_qty)

    def open_log_lines():
        return k8s_client.open_log_stream(core_v1, namespace, pod_name, container)

    try:
        result = run_monitor(
            get_phase=get_phase,
            get_metrics=get_metrics,
            open_log_lines=open_log_lines,
            metrics_writer=metrics_writer,
            events_writer=events_writer,
            metrics_interval=metrics_interval,
            log_error_fn=lambda msg: print(msg, file=sys.stderr),
        )
    finally:
        metrics_writer.close()
        events_writer.close()

    summary = build_summary(
        pod=pod_name,
        namespace=namespace,
        container=container,
        start_time=result["start_time"],
        end_time=result["end_time"],
        duration_seconds=result["duration_seconds"],
        interrupted=result["interrupted"],
        cpu_stat=result["cpu_stat"],
        memory_stat=result["memory_stat"],
        files_total=result["files_total"],
        prefixes_total=result["prefixes_total"],
    )
    write_summary(os.path.join(output_dir, "summary.json"), summary)
    return summary


def main(argv=None):
    args = parse_args(argv)
    try:
        config.load_kube_config()
        core_v1 = client.CoreV1Api()
        custom_api = client.CustomObjectsApi()
        run(args.pod, args.namespace, args.container, args.output, core_v1, custom_api)
    except (RuntimeError, ValueError, ApiException, ConfigException) as exc:
        print(f"error: {exc}", file=sys.stderr)
        sys.exit(1)
