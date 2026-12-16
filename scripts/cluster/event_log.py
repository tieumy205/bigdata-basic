"""Đọc nhật ký sự kiện Spark và tổng hợp các tác vụ thành công theo executor."""

from collections import Counter
import json


def load_json_lines(directory):
    """Đọc lần lượt từng sự kiện JSON từ các tệp nhật ký Spark."""
    for path in sorted(directory.rglob("events_*")):
        if path.is_file() and not path.name.startswith("."):
            with path.open(encoding="utf-8") as events:
                for line in events:
                    try:
                        yield json.loads(line)
                    except json.JSONDecodeError:
                        if line.endswith("\n"):
                            raise
                        # JVM dừng đột ngột có thể khiến sự kiện cuối chỉ được ghi một phần.


def aggregate_events(folder):
    """Tổng hợp số tác vụ, lượng dữ liệu shuffle và lượng dữ liệu tràn từ nhật ký Spark."""
    tasks = Counter()
    hosts = {}
    totals = Counter()
    for event in load_json_lines(folder):
        if event["Event"] == "SparkListenerExecutorAdded":
            hosts[event["Executor ID"]] = event["Executor Info"]["Host"]
        if event["Event"] != "SparkListenerTaskEnd" or event["Task End Reason"]["Reason"] != "Success":
            continue
        metrics = event["Task Metrics"]
        tasks[event["Task Info"]["Executor ID"]] += 1
        read = metrics.get("Shuffle Read Metrics", {})
        remote = read.get("Remote Bytes Read", 0)
        totals["remote_read_bytes"] += remote
        totals["shuffle_read_bytes"] += remote + read.get("Local Bytes Read", 0)
        totals["shuffle_write_bytes"] += metrics.get("Shuffle Write Metrics", {}).get("Shuffle Bytes Written", 0)
        totals["memory_spill_bytes"] += metrics["Memory Bytes Spilled"]
        totals["disk_spill_bytes"] += metrics["Disk Bytes Spilled"]
    return dict(active_executors=len(tasks), tasks=dict(tasks), hosts=hosts, **totals)
