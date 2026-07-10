import csv
import json


class MetricsCsvWriter:
    def __init__(self, path):
        self._file = open(path, "w", newline="")
        self._writer = csv.writer(self._file)
        self._writer.writerow(["timestamp", "cpu_millicores", "memory_mib"])
        self._file.flush()

    def write_sample(self, timestamp, cpu_millicores, memory_mib):
        self._writer.writerow([timestamp, cpu_millicores, memory_mib])
        self._file.flush()

    def close(self):
        self._file.close()


class EventsCsvWriter:
    def __init__(self, path):
        self._file = open(path, "w", newline="")
        self._writer = csv.writer(self._file)
        self._writer.writerow(
            ["timestamp", "event_type", "elapsed_seconds", "count", "cumulative_count"]
        )
        self._file.flush()

    def write_event(self, timestamp, event_type, elapsed_seconds, count, cumulative_count):
        self._writer.writerow([timestamp, event_type, elapsed_seconds, count, cumulative_count])
        self._file.flush()

    def close(self):
        self._file.close()


def write_summary(path, summary):
    with open(path, "w") as f:
        json.dump(summary, f, indent=2)
        f.write("\n")
