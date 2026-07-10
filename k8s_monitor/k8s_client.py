import time

from kubernetes.client.rest import ApiException


def get_pod(core_v1, namespace, pod_name):
    try:
        return core_v1.read_namespaced_pod(name=pod_name, namespace=namespace)
    except ApiException as exc:
        if exc.status == 404:
            return None
        raise


def get_pod_phase(core_v1, namespace, pod_name):
    pod = get_pod(core_v1, namespace, pod_name)
    return pod.status.phase if pod is not None else None


def resolve_container_name(container_names, explicit=None):
    if explicit is not None:
        if explicit not in container_names:
            raise ValueError(
                f"container {explicit!r} not found in pod; available: {container_names}"
            )
        return explicit
    if len(container_names) != 1:
        raise ValueError(
            f"pod has {len(container_names)} containers {container_names}; specify --container"
        )
    return container_names[0]


def wait_for_pod_running(core_v1, namespace, pod_name, poll_interval=1.0, sleep_fn=time.sleep):
    while True:
        pod = get_pod(core_v1, namespace, pod_name)
        if pod is None:
            raise RuntimeError(f"pod {pod_name!r} not found in namespace {namespace!r}")
        phase = pod.status.phase
        if phase in ("Running", "Succeeded", "Failed"):
            return pod
        sleep_fn(poll_interval)


def extract_container_usage(metrics_object, container_name):
    for container in metrics_object.get("containers", []):
        if container.get("name") == container_name:
            usage = container["usage"]
            return usage["cpu"], usage["memory"]
    raise ValueError(f"container {container_name!r} not found in metrics response")


def get_container_metrics_raw(custom_objects_api, namespace, pod_name):
    return custom_objects_api.get_namespaced_custom_object(
        group="metrics.k8s.io",
        version="v1beta1",
        namespace=namespace,
        plural="pods",
        name=pod_name,
    )


def stream_log_lines(chunk_iterable):
    buffer = b""
    for chunk in chunk_iterable:
        buffer += chunk
        while b"\n" in buffer:
            line, buffer = buffer.split(b"\n", 1)
            yield line.decode("utf-8", errors="replace")
    if buffer:
        yield buffer.decode("utf-8", errors="replace")


def open_log_stream(core_v1, namespace, pod_name, container_name):
    response = core_v1.read_namespaced_pod_log(
        name=pod_name,
        namespace=namespace,
        container=container_name,
        follow=True,
        timestamps=True,
        _preload_content=False,
    )
    return stream_log_lines(response.stream(amt=1024, decode_content=True))
