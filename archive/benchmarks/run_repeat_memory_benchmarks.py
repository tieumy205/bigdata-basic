"""Đo lặp xen kẽ các cấu hình và giới hạn RAM bằng systemd trên Linux."""

import argparse
from collections import defaultdict
import json
import os
from pathlib import Path
import re
import statistics
import subprocess
import sys
import tempfile
import time

from pm25_pipeline.cli import create_spark_session, run_pipeline
from pm25_pipeline.config import PipelineConfig
from run_resource_benchmark import task_totals

METRICS = Path("docs/data/clean/metrics")
GIB = 1024**3


def write_json(path, data):
    pending = path.with_suffix(".tmp")
    pending.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    pending.replace(path)


def spark_worker(args):
    # Ở chế độ cục bộ, driver và các tác vụ dùng chung vùng nhớ heap của JVM.
    # Đặt Xmx qua spark-submit trước khi khởi động JVM.
    from pyspark.sql import SparkSession

    config = PipelineConfig(
        clean_dir=Path("clean"), months=tuple(
            f"{year}-{month:02d}" for year in range(2026 - args.months // 12, 2026)
            for month in range(1, 13)
        ),
        spark_master=f"local[{args.workers}]", shuffle_partitions=48 if args.months == 36 else 32,
    )
    if args.heap_mib:
        spark = (
            SparkSession.builder.appName(config.app_name).master(config.spark_master)
            .config("spark.driver.memory", f"{args.heap_mib}m")
            .config("spark.executor.memory", f"{args.heap_mib}m")
            .config("spark.sql.execution.arrow.pyspark.enabled", "true")
            .config("spark.sql.shuffle.partitions", str(config.shuffle_partitions))
            .config("spark.ui.showConsoleProgress", "false").getOrCreate()
        )
    else:
        spark = create_spark_session(config)
    config = PipelineConfig(**{**vars(config), "clean_dir": args.directory / "clean"})
    try:
        result = run_pipeline(config, spark)
        write_json(args.directory / "spark-timing.json", {
            "hourly_rows": result["clean_hourly"]["spine_rows"],
            "episodes": result["episodes"]["episode_count"],
            "timings_sec": result["timings_sec"],
        })
    finally:
        spark.stop()


def cgroup_readings():
    entry = Path("/proc/self/cgroup").read_text().splitlines()[0].split(":", 2)[-1]
    folder = Path("/sys/fs/cgroup") / entry.lstrip("/")
    return {
        "memory_max_bytes": int((folder / "memory.max").read_text()),
        "memory_peak_bytes": int((folder / "memory.peak").read_text()),
        "memory_events": dict((k, int(v)) for k, v in
                              (line.split() for line in (folder / "memory.events").read_text().splitlines())),
    }


def watched(command, directory):
    """Chạy lệnh trong tiến trình con để tiến trình cha ghi nhận sự kiện hết bộ nhớ của cgroup."""
    result = subprocess.run(command, check=False)
    write_json(directory / "cgroup.json", cgroup_readings())
    return result.returncode if result.returncode >= 0 else 128 - result.returncode


def trial(engine, months, workers=None, cap=None):
    with tempfile.TemporaryDirectory(prefix="pm25-r2-") as temp:
        root = Path(temp)
        events = root / "events"
        events.mkdir()
        heap = ({2: 768, 4: 1536}[cap] if cap else 4096) if engine == "spark" else None
        result = {"engine": engine, "months": months, "workers": workers,
                  "ram_cap_gib": cap, "spark_driver_and_executor_mib": heap}
        submit = [
            "--conf", "spark.ui.enabled=false", "--conf", "spark.eventLog.enabled=true",
            "--conf", f"spark.eventLog.dir={events.as_uri()}", "--conf", "spark.eventLog.compress=false",
        ]
        if heap:
            submit += ["--driver-memory", f"{heap}m", "--executor-memory", f"{heap}m"]
        env = {"SPARK_LOCAL_IP": "127.0.0.1", "TMPDIR": str(root),
               "PYSPARK_PYTHON": sys.executable, "PYSPARK_DRIVER_PYTHON": sys.executable,
               "PYSPARK_SUBMIT_ARGS": " ".join([*submit, "pyspark-shell"])}
        if engine == "pandas":
            command = [sys.executable, str(Path("scripts/cluster/pandas_baseline.py").resolve()),
                       "--worker-months", str(months), "--compare"]
        else:
            command = [sys.executable, str(Path(__file__).resolve()), "--spark-worker",
                       "--months", str(months), "--workers", str(workers), "--directory", temp]
            if cap:
                command += ["--heap-mib", str(heap)]
        if cap:
            command = [
                "systemd-run", "--user", "--wait", "--pipe", f"--working-directory={Path.cwd()}",
                f"--property=MemoryMax={cap * GIB}", "--property=MemorySwapMax=0",
                "--property=OOMPolicy=continue",
                *[f"--setenv={key}={value}" for key, value in env.items()],
                sys.executable, str(Path(__file__).resolve()), "--watch", temp, *command,
            ]
        t0 = time.perf_counter_ns()
        completed = subprocess.run(command, env=os.environ | env, capture_output=True, text=True, check=False)
        result["elapsed_sec_including_launch"] = (time.perf_counter_ns() - t0) / 1e9
        result["returncode"] = completed.returncode
        cgroup = root / "cgroup.json"
        if cgroup.exists():
            result.update(json.loads(cgroup.read_text()))
        oom = result.get("memory_events", {}).get("oom_kill", 0)
        if completed.returncode:
            full_log = completed.stderr + "\n" + completed.stdout
            result["status"] = ("cgroup_oom" if oom or "result: oom-kill" in full_log else
                                "heap_oom" if "OutOfMemoryError" in full_log or "MemoryError" in full_log else "failed")
            markers = [line for line in completed.stderr.splitlines()
                       if re.match(r"^(decode \d|reload hourly|sort hourly)", line)]
            if markers:
                result["last_phase"] = markers[-1]
            for path, label in (("high_pm25_episodes_csv", "episode outputs"), ("hourly_pm25_weather.parquet", "hourly output")):
                if (root / "clean" / path / "_SUCCESS").is_file():
                    result["last_completed_spark_output"] = label
                    break
            print(full_log[-5500:], file=sys.stderr, flush=True)
        elif engine == "pandas":
            result.update(json.loads(completed.stdout.splitlines()[-1]))
        else:
            result.update(json.loads((root / "spark-timing.json").read_text()))
            result["wall_sec"] = result["timings_sec"]["total_pipeline"]
            result["status"] = "ok"
        if engine == "spark":
            result["spark_task_totals"] = task_totals(events)
        return result


def aggregate(rows):
    groups = defaultdict(list)
    for row in rows:
        if row["status"] == "ok":
            groups[row["workers"] if row["engine"] == "spark" else row["months"]].append(row)
    return {key: {field: {"mean": statistics.mean(values), "sample_sd": statistics.stdev(values) if len(values)>1 else None,
                          "min": min(values), "max": max(values)}
                  for field in ["wall_sec", "elapsed_sec_including_launch", "peak_rss_kib"] if field in group[0]
                  for values in [[row[field] for row in group]]}
            for key, group in groups.items()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--spark-worker", action="store_true")
    parser.add_argument("--months", type=int)
    parser.add_argument("--workers", type=int)
    parser.add_argument("--heap-mib", type=int)
    parser.add_argument("--directory", type=Path)
    parser.add_argument("--only", choices=("limits", "spark", "pandas"))
    if sys.argv[1:2] == ["--watch"]:
        raise SystemExit(watched(sys.argv[3:], Path(sys.argv[2])))
    args = parser.parse_args()
    if args.spark_worker:
        spark_worker(args)
        return

    if args.only in (None, "limits"):
        result = {"swap_max_bytes": 0, "cache_flushed": False, "runs": []}
        write_json(METRICS / "memory_limits.json", result)
        for engine, months, cap in [("pandas", 36, None), *[
            (engine, months, cap) for months in (12, 36) for cap in (2, 4) for engine in ("pandas", "spark")
        ]]:
            print("starting", engine, months, cap, flush=True)
            row = trial(engine, months, 4 if engine == "spark" else None, cap)
            result["runs"].append(row)
            write_json(METRICS / "memory_limits.json", result)
            print(row, flush=True)

    orders = {"pandas": [[1, 6, 12], [6, 12, 1], [12, 1, 6]],
              "spark": [[4, 1, 8, 2], [8, 2, 1, 4], [2, 4, 8, 1]]}
    for engine, schedule in orders.items():
        if args.only not in (None, engine):
            continue
        result = {"cache_flushed": False, "schedule": schedule, "runs": []}
        for repeat, block in enumerate(schedule, 1):
            for level in block:
                print("starting", engine, repeat, level, flush=True)
                row = trial(engine, 12 if engine == "spark" else level, level if engine == "spark" else None)
                row["repeat"] = repeat
                result["runs"].append(row)
                result["aggregate"] = aggregate(result["runs"])
                write_json(METRICS / f"{engine}_repeats.json", result)
                print(row, flush=True)


if __name__ == "__main__":
    main()
