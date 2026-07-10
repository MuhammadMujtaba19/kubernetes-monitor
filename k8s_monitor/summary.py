class RunningStat:
    def __init__(self):
        self.count = 0
        self.total = 0.0
        self.min = None
        self.max = None

    def add(self, value):
        self.count += 1
        self.total += value
        self.min = value if self.min is None else min(self.min, value)
        self.max = value if self.max is None else max(self.max, value)

    def as_dict(self):
        avg = self.total / self.count if self.count else 0
        return {"min": self.min, "max": self.max, "avg": avg}


def build_summary(
    pod,
    namespace,
    container,
    start_time,
    end_time,
    duration_seconds,
    interrupted,
    cpu_stat,
    memory_stat,
    files_total,
    prefixes_total,
):
    files_per_sec = files_total / duration_seconds if duration_seconds else 0
    prefixes_per_sec = prefixes_total / duration_seconds if duration_seconds else 0
    return {
        "pod": pod,
        "namespace": namespace,
        "container": container,
        "start_time": start_time,
        "end_time": end_time,
        "duration_seconds": duration_seconds,
        "interrupted": interrupted,
        "cpu_millicores": cpu_stat.as_dict(),
        "memory_mib": memory_stat.as_dict(),
        "files": {"total": files_total, "avg_per_sec": files_per_sec},
        "prefixes": {"total": prefixes_total, "avg_per_sec": prefixes_per_sec},
    }
