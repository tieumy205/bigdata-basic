"""Đo ba lượt cho mỗi cấu hình một, hai và ba worker Spark Standalone trên dữ liệu đã tải lên."""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
from math import isfinite
from statistics import mean, stdev
import subprocess
import time
from tempfile import TemporaryDirectory
from urllib.request import urlopen

import numpy as np
import pyarrow.parquet as pq

from pm25_pipeline.storage import s3
if __package__:
    from .event_log import aggregate_events
else:
    from event_log import aggregate_events

ROOT = Path(__file__).resolve().parents[2]
DEPLOY = ROOT / "deploy/spark-cluster"
WORKERS = [f"spark-worker-{i}" for i in range(1, 4)]
ORDER = (1, 2, 3, 2, 3, 1, 3, 1, 2)


def compose(*args, **kwargs):
    return subprocess.run(["docker", "compose", *args], cwd=DEPLOY, check=True, **kwargs)


def select_workers(count):
    if count < len(WORKERS):
        compose("stop", *WORKERS[count:])
    compose("up", "-d", "spark-master", *WORKERS[:count])
    for _ in range(120):
        try:
            with urlopen("http://127.0.0.1:18080/json/", timeout=3) as response:
                workers = json.load(response)["workers"]
            if sum(w["state"] == "ALIVE" for w in workers) == count:
                return
        except OSError:
            pass
        time.sleep(1)
    raise RuntimeError(f"Master did not register {count} live workers")


def local_reference(clean, months):
    stats = json.loads((clean / "metrics/run_report.json").read_text())
    hourly = clean / "hourly_pm25_weather.parquet"
    periods = {
        (int(folder.parent.name.removeprefix("year=")), int(folder.name.removeprefix("month=")))
        for folder in hourly.glob("year=*/month=*")
    }
    first_year = 2026 - months // 12
    expected_periods = {(year, month) for year in range(first_year, 2026) for month in range(1, 13)}
    if periods != expected_periods or stats["clean_hourly"]["start_hour_utc"][:4] != str(first_year):
        raise ValueError("Local reference must cover precisely the chosen period")
    total = 0.0
    valid = rows = 0
    for f in hourly.rglob("*.parquet"):
        values = pq.ParquetFile(f).read(columns=["pm25_ugm3"]).column(0).to_numpy()
        rows += len(values)
        valid += int(np.isfinite(values).sum())
        total += float(np.nansum(values))
    episodes = sum(pq.ParquetFile(f).metadata.num_rows for f in (clean / "high_pm25_episodes.parquet").rglob("*.parquet"))
    expected = {36: (11915712, 38990), 72: (23831424, 78584)}
    if (rows, episodes) != expected[months]:
        raise ValueError(f"Unexpected local output: {rows} rows and {episodes} episodes")
    return dict(rows=rows, episodes=episodes, pm25_mean=total/valid)


def task_metrics(app_id):
    with TemporaryDirectory(prefix="pm25-events-") as directory:
        folder = Path(directory) / "events"
        compose("cp", f"spark-history:/events/eventlog_v2_{app_id}", str(folder))
        return aggregate_events(folder)


def summarize(runs):
    result = {}
    for n in sorted({r["workers"] for r in runs}):
        times = [r["timings_sec"]["total_pipeline"] for r in runs if r["workers"] == n and r["verified"]]
        if times:
            result[n] = dict(count=len(times), mean=mean(times), sd=stdev(times) if len(times)>1 else None,
                             minimum=min(times), maximum=max(times))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--months", type=int, choices=(36,72), default=36)
    parser.add_argument("--local-clean", type=Path, required=True)
    parser.add_argument("--resume", type=Path, help="Continue this experiment after an infrastructure interruption")
    args = parser.parse_args()
    ref = local_reference(args.local_clean, args.months)
    if args.resume:
        output = args.resume
        result = json.loads(output.read_text())
        if result["local_reference"] != ref or result["months"] != args.months or not all(r["verified"] for r in result["runs"]):
            raise ValueError("Incompatible or numerically invalid prior experiment")
    else:
        key = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        result = dict(id=key, months=args.months, local_reference=ref, order=ORDER, runs=[],
                      cluster=dict(master="spark://spark-master:7077", executor_cores=1,
                                   shuffle_partitions=16, adaptive_enabled=True,
                                   worker_cap_mib=2432, executor_heap_mib=1152),
                      period_utc=[f"{2026-args.months//12}-01-01", "2025-12-31"])
        output = ROOT / f"docs/data/clean/metrics/standalone_{args.months}m_{key}.json"
    def save():
        result["summary_seconds"] = summarize(result["runs"])
        output.parent.mkdir(parents=True, exist_ok=True)
        tmp = output.with_suffix(".tmp")
        tmp.write_text(json.dumps(result, indent=2)+"\n")
        tmp.replace(output)
    save()
    print(output, flush=True)
    months = [f"{y}-{m:02d}" for y in range(2026-args.months//12,2026) for m in range(1,13)]
    for index in range(len(result["runs"]), len(ORDER)):
        n = ORDER[index]
        select_workers(n)
        prefix = f"clean-cluster/{result['id']}/run-{index+1}-w{n}"
        log = DEPLOY / "state" / f"{result['id']}-run-{index+1}.log"
        print(f"Run {index+1}/9 with {n} worker(s)", flush=True)
        with log.open("w") as fh:
            compose("run","--rm","--use-aliases","spark-submit","--months",*months,
                    "--shuffle-partitions","16","--output-root","s3a://"+prefix,stdout=fh,stderr=subprocess.STDOUT)
        report = json.loads(s3().cat_file(prefix + "/metrics/run_report.json"))
        audit = report["clean_hourly"]
        diff = abs(audit["vn_mean_pm25_unrounded"] - ref["pm25_mean"])
        perf = task_metrics(report["spark_application_id"])
        correct = (audit["spine_rows"] == ref["rows"] and report["episodes"]["episode_count"] == ref["episodes"]
                   and isfinite(diff) and diff <= 1e-10)
        topology = len(perf["tasks"]) == n and len(set(perf["hosts"].values())) == n
        verified = correct and topology and (n == 1 or perf.get("remote_read_bytes",0) > 0)
        result["runs"].append(dict(workers=n, prefix=prefix, app_id=report["spark_application_id"],
                                   timings_sec=report["timings_sec"], rows=audit["spine_rows"],
                                   episodes=report["episodes"]["episode_count"], pm25_mean=audit["vn_mean_pm25_unrounded"],
                                   mean_abs_difference=diff, execution=perf, verified=verified))
        save()
        if not verified:
            raise RuntimeError(f"Validation failed, stopping immediately: {output}")
        print(f"Verified {report['timings_sec']['total_pipeline']:.3f} s", flush=True)


if __name__ == "__main__":
    main()
