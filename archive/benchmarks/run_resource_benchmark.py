"""Đo cùng tải 12 tháng bằng một phiên Spark cục bộ mới cho mỗi lượt."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from pm25_pipeline.cli import run_pipeline
from pm25_pipeline.config import PipelineConfig

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from scripts.cluster.event_log import load_json_lines

METRICS = Path("docs/data/clean/metrics")
TASK_FIELDS = ("Executor Run Time", "Executor CPU Time", "Executor Deserialize Time",
               "JVM GC Time", "Memory Bytes Spilled", "Disk Bytes Spilled",
               "Result Serialization Time")


def task_totals(events):
    totals = dict.fromkeys(TASK_FIELDS, 0)
    totals.update(tasks=0, input_bytes=0, output_bytes=0, shuffle_read_bytes=0,
                  shuffle_write_bytes=0, shuffle_fetch_wait_ms=0)
    for event in load_json_lines(events):
        if event["Event"] != "SparkListenerTaskEnd" or event["Task End Reason"]["Reason"] != "Success":
            continue
        metrics = event["Task Metrics"]
        totals["tasks"] += 1
        for name in TASK_FIELDS:
            totals[name] += metrics.get(name, 0)
        read = metrics.get("Shuffle Read Metrics", {})
        totals["input_bytes"] += metrics.get("Input Metrics", {}).get("Bytes Read", 0)
        totals["output_bytes"] += metrics.get("Output Metrics", {}).get("Bytes Written", 0)
        totals["shuffle_read_bytes"] += read.get("Remote Bytes Read", 0) + read.get("Local Bytes Read", 0)
        totals["shuffle_write_bytes"] += metrics.get("Shuffle Write Metrics", {}).get("Shuffle Bytes Written", 0)
        totals["shuffle_fetch_wait_ms"] += read.get("Fetch Wait Time", 0)
    return totals


def disk_info():
    mount_source = subprocess.check_output(["findmnt", "-n", "-o", "SOURCE", "-T", "."], text=True).strip()
    disk = subprocess.check_output(["lsblk", "-n", "-o", "PKNAME", mount_source], text=True).strip()
    return subprocess.check_output(
        ["lsblk", "-d", "-n", "-o", "MODEL,SIZE,ROTA,TRAN", f"/dev/{disk}"], text=True,
    ).strip()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.workers:
        cfg = PipelineConfig(
            clean_dir=args.output,
            months=tuple(f"2025-{month:02d}" for month in range(1, 13)),
            spark_master=f"local[{args.workers}]", shuffle_partitions=32,
        )
        run_pipeline(cfg)
        return
    cpu = subprocess.check_output(["lscpu", "-J"], text=True)
    cpu = {row["field"].rstrip(":"): row["data"] for row in json.loads(cpu)["lscpu"]}
    results = {
        "environment": {
            "cpu": cpu["Model name"], "cores_per_socket": int(cpu["Core(s) per socket"]),
            "sockets": int(cpu["Socket(s)"]), "available_logical_cpus": len(os.sched_getaffinity(0)),
            "ram_kib": int(Path("/proc/meminfo").read_text().splitlines()[0].split()[1]),
            "storage": disk_info(),
        },
        "months": [f"2025-{month:02d}" for month in range(1, 13)],
        "shuffle_partitions": 32,
        "runs": [],
    }
    for workers in (1, 2, 4, 8):
        if workers > results["environment"]["available_logical_cpus"]:
            break
        with tempfile.TemporaryDirectory(prefix="pm25-resources-") as temp:
            root = Path(temp)
            events, output = root / "events", root / "clean"
            events.mkdir()
            env = os.environ | {
                "SPARK_LOCAL_IP": "127.0.0.1",
                "PYSPARK_SUBMIT_ARGS": (
                    "--conf spark.ui.enabled=false --conf spark.eventLog.enabled=true "
                    f"--conf spark.eventLog.dir={events.as_uri()} "
                    "--conf spark.eventLog.compress=false pyspark-shell"
                ),
            }
            completed = subprocess.run(
                [sys.executable, __file__, "--workers", str(workers),
                 "--output", os.path.relpath(output)], env=env, check=False,
            )
            if completed.returncode:
                run = {"workers": workers, "status": "failed", "returncode": completed.returncode}
            else:
                report = json.loads((output / "metrics" / "run_report.json").read_text())
                run = {
                    "workers": workers, "status": "ok",
                    "hourly_rows": report["clean_hourly"]["spine_rows"],
                    "episodes": report["episodes"]["episode_count"],
                    "timings_sec": report["timings_sec"], "spark_task_totals": task_totals(events),
                }
                baseline = next((r for r in results["runs"] if r["workers"] == 1 and r["status"] == "ok"), None)
                wall = run["timings_sec"]["total_pipeline"]
                if workers == 1 or baseline:
                    run["speedup"] = (baseline["timings_sec"]["total_pipeline"] if baseline else wall) / wall
            results["runs"].append(run)
            (METRICS / "spark_resource_benchmark.json").write_text(
                json.dumps(results, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
            )
            print(run, flush=True)


if __name__ == "__main__":
    main()
