"""Chạy lần lượt các thí nghiệm Spark và Pandas với dữ liệu trên MinIO.

Các phép đo khảo sát quy mô dữ liệu, giới hạn RAM và khả năng hoàn tất
khi mất worker trên Linux có cgroup v2.
"""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
from statistics import mean, stdev
import subprocess
from tempfile import TemporaryDirectory
import time
from urllib.request import urlopen

import numpy as np
import pyarrow.parquet as pq

from pm25_pipeline.storage import s3
if __package__:
    from .benchmark import DEPLOY, ROOT, WORKERS
    from .event_log import aggregate_events, load_json_lines
else:
    from benchmark import DEPLOY, ROOT, WORKERS
    from event_log import aggregate_events, load_json_lines

STATE = DEPLOY / "state"
TIMEOUT = 1800
LOADS = (1, 6, 12, 24, 36)
CAPS = (2, 3, 4, 6)
METRICS = ROOT / "docs/data/clean/metrics"


def docker(*args, check=True):
    return subprocess.run(["docker", *args], cwd=DEPLOY, text=True, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, check=check).stdout.strip()


def compose(*args):
    return docker("compose", *args)


def periods(n):
    """Trả về n tháng liên tiếp theo thứ tự thời gian, kết thúc ở tháng 12/2025."""
    return [f"{2025-i//12}-{12-i%12:02d}" for i in reversed(range(n))]


def reference(clean, n):
    """Tính số liệu đối chiếu từ Parquet cục bộ cho n tháng cuối kỳ.

    Nếu một đợt bắt đầu trước kỳ đo, chỉ tính đợt đó khi phần nằm trong kỳ
    vẫn kéo dài ít nhất 12 giờ.
    """
    months = periods(n)
    rows = valid = 0
    total = 0.0
    for ym in months:
        year, month = map(int, ym.split("-"))
        parts = sorted((clean / "hourly_pm25_weather.parquet" / f"year={year}" / f"month={month}").glob("*.parquet"))
        if not parts:
            raise ValueError(f"Missing local Parquet for {ym}")
        for part in parts:
            values = pq.ParquetFile(part).read(columns=["pm25_ugm3"]).column(0).to_numpy()
            rows += len(values)
            valid += int(np.isfinite(values).sum())
            total += np.nansum(values)
    start = np.datetime64(months[0] + "-01", "h")
    end = np.datetime64("2026-01-01", "h")
    episodes = 0
    for part in (clean / "high_pm25_episodes.parquet").rglob("*.parquet"):
        table = pq.ParquetFile(part).read(columns=["start_hour_utc", "end_hour_utc"])
        a, b = [np.asarray(c.to_numpy(), dtype="datetime64[h]") for c in table.columns]
        hours = np.minimum(b + np.timedelta64(1, "h"), end) - np.maximum(a, start)
        episodes += int((hours >= np.timedelta64(12, "h")).sum())
    return dict(rows=rows, episodes=episodes, pm25_mean=total/valid)


def schedule(experiment):
    if experiment == "failure":
        return [("spark", 36)] * 3
    levels = LOADS if experiment == "scale" else CAPS
    order = []
    for repeat in range(3):
        for i, level in enumerate(levels[repeat:] + levels[:repeat]):
            engines = ("pandas", "spark") if (repeat+i)%2 == 0 else ("spark", "pandas")
            order.extend((engine, level) for engine in engines)
    return order


def configure(engine, cap):
    # Chia RAM theo tỷ lệ 1664:2432:2432:2432 và cộng phần dư do làm tròn cho driver.
    worker = 2432 if cap is None else cap*1024*2432//8960
    driver = 1664 if cap is None else cap*1024-3*worker
    values = dict(WORKER_MIB=worker, DRIVER_MIB=driver, DRIVER_HEAP_MIB=driver*1024//1664,
                  WORKER_ADVERTISED_MIB=worker*1408//2432, PANDAS_MIB=(cap or 8)*1024)
    os.environ.update({k: str(v) for k,v in values.items()})
    if engine == "pandas":
        return dict(compute_limit_mib=values["PANDAS_MIB"], cores=1)
    return dict(executor_cores=1, workers=3, driver_heap_mib=values["DRIVER_HEAP_MIB"], executor_heap_mib=worker*1152//2432,
                worker_advertised_mib=values["WORKER_ADVERTISED_MIB"],
                compute_limit_mib=driver+3*worker if engine=="spark" else values["PANDAS_MIB"])


def reset_services(engine):
    compose("down", "--remove-orphans")
    services = ["minio"]
    if engine == "spark":
        services += ["spark-master", *WORKERS]
    compose("up", "-d", "minio")
    if engine == "spark":
        compose("up", "-d", "spark-master")
        for _ in range(45):
            try:
                with urlopen("http://127.0.0.1:18080/json/", timeout=2):
                    break
            except OSError:
                time.sleep(1)
        compose("up", "-d", *WORKERS)
    for _ in range(120):
        try:
            with urlopen("http://localhost:19000/minio/health/ready", timeout=2):
                pass
            if engine == "spark":
                with urlopen("http://localhost:18080/json/", timeout=2) as r:
                    if sum(w["state"]=="ALIVE" for w in json.load(r)["workers"]) != 3:
                        time.sleep(1)
                        continue
            return services
        except OSError:
            time.sleep(1)
    raise RuntimeError("MinIO or the three workers did not become ready")


def container_info(cid):
    info = json.loads(docker("inspect", cid))[0]
    cg = Path("/sys/fs/cgroup/system.slice") / f"docker-{info['Id']}.scope"
    if not (cg/"memory.peak").exists():
        raise RuntimeError(f"Missing cgroup v2 counters for {cid}")
    return cg, dict(id=info["Id"], image=info["Config"]["Image"], image_id=info["Image"],
                    cpu_quota_cores=info["HostConfig"]["NanoCpus"]/1e9 or None,
                    mem_limit_bytes=info["HostConfig"]["Memory"],
                    memswap_limit_bytes=info["HostConfig"]["MemorySwap"])


def sample(cgroups, counters):
    for name, cg in cgroups.items():
        try:
            peak = int((cg/"memory.peak").read_text())
            events = dict(line.split() for line in (cg/"memory.events").read_text().splitlines())
            counters[name] = dict(peak_bytes=peak, oom_kill=int(events["oom_kill"]))
        except FileNotFoundError:
            pass


def event_metrics(driver, before):
    folders = docker("exec", driver, "ls", "-1", "/events").splitlines()
    new = sorted(set(folders)-before)
    events = [f for f in new if f.startswith("eventlog_v2_")]
    if not events:
        return {}
    folder = events[-1]
    with TemporaryDirectory() as temp:
        dest = Path(temp)/"events"
        docker("cp", f"{driver}:/events/{folder}", str(dest))
        result = aggregate_events(dest)
        result["app_id"] = folder.removeprefix("eventlog_v2_")
        seen = set()
        result["reexecuted_partition_attempts"] = 0
        result["retried_task_attempts"] = 0
        result["unsuccessful_task_ends"] = 0
        for e in load_json_lines(dest):
            if e["Event"] == "SparkListenerTaskEnd":
                task = (e["Stage ID"], e["Task Info"]["Index"])
                result["reexecuted_partition_attempts"] += int(task in seen)
                seen.add(task)
                result["retried_task_attempts"] += int(e["Task Info"].get("Attempt",0)>0)
                result["unsuccessful_task_ends"] += int(e["Task End Reason"]["Reason"]!="Success")
            if e["Event"] == "SparkListenerJobStart":
                result["last_job_description"] = e.get("Properties",{}).get("spark.job.description") or e.get("Stage Infos",[{}])[-1].get("Stage Name")
    return result


def failure_stage(driver):
    code = """import json,urllib.request as u
base='http://localhost:4040/api/v1/applications'
app=json.load(u.urlopen(base,timeout=2))[0]['id']
print(json.dumps(json.load(u.urlopen(base+'/'+app+'/stages?status=active',timeout=2))))"""
    raw = docker("exec", driver, "python", "-c", code, check=False)
    if not raw:
        return None
    for stage in json.loads(raw):
        if "joiner.py" in stage["name"] or stage["name"].startswith("parquet at "):
            return stage["stageId"]
    return None


def run_one(exp, idx, engine, level, result, ref):
    n = level if exp=="scale" else 36
    cfg = configure(engine, level if exp=="memory" else None)
    for attempt in range(3):
        try:
            services = reset_services(engine)
            break
        except RuntimeError as error:
            result.setdefault("setup_interruptions", []).append(dict(
                before_index=idx, error=str(error), logs=compose("logs","--tail","5")[-2500:]))
            if attempt == 2:
                raise
    service = "spark-submit" if engine=="spark" else "pandas-baseline"
    cid = compose("run", "-d", "--use-aliases", "--entrypoint", "sleep", service, "infinity").splitlines()[-1]
    containers = {name:compose("ps","-q",name) for name in services}
    containers[service] = cid
    prefix = f"clean-cluster/{exp}-{result['id']}/scratch"
    fs = s3()
    if fs.exists(prefix):
        fs.rm(prefix, recursive=True)
    run = dict(index=idx, engine=engine, level=level, periods=periods(n), prefix=prefix, resources=cfg,
               cgroups={}, containers={}, status="started", verified=None)
    cgroups = {}
    for name, container in containers.items():
        cg, run["containers"][name] = container_info(container)
        cgroups[name] = cg
    before = set(docker("exec",cid,"ls","-1","/events").splitlines()) if engine=="spark" else set()
    if engine=="spark":
        # Driver ưu tiên cấu hình trong image nên chỉ sửa container tạm của lượt đo này.
        docker("exec", cid, "sed", "-i", "-e", f"s/^spark.executor.memory .*/spark.executor.memory {cfg['executor_heap_mib']}m/",
               "-e", f"s/^spark.driver.memory .*/spark.driver.memory {cfg['driver_heap_mib']}m/", "/app/conf/spark-defaults.conf")
        command = ["spark-submit","--deploy-mode","client","--driver-memory",str(cfg["driver_heap_mib"])+"m",
                   "--executor-memory",str(cfg["executor_heap_mib"])+"m", "/app/submit.py","--spark-master",
                   "spark://spark-master:7077","--input-root","s3://raw","--months",*periods(n),
                   "--shuffle-partitions","16","--output-root","s3a://"+prefix]
    else:
        command = ["python","/app/pandas_baseline.py","--periods",*periods(n),"--s3-output-prefix",prefix]
    # wait4 vẫn ghi nhận RSS cực đại của tiến trình con khi cgroup dừng Pandas.
    wrapper = """import os,sys,subprocess,json
p=subprocess.Popen(sys.argv[1:])
_,status,usage=os.wait4(p.pid,0)
print('PROCESS_RSS_KIB='+str(usage.ru_maxrss),flush=True)
code=os.waitstatus_to_exitcode(status)
sys.exit(code if code>=0 else 128-code)"""
    log = STATE / f"{exp}-{result['id']}-{idx}.log"
    run["log"] = str(log.relative_to(ROOT))
    start = time.monotonic()
    timed_out = False
    with log.open("w") as fh:
        proc = subprocess.Popen(["docker","exec", cid,"python","-c",wrapper,*command],stdout=fh,stderr=subprocess.STDOUT)
        next_fault_check = 60
        while proc.poll() is None:
            sample(cgroups,run["cgroups"])
            elapsed = time.monotonic()-start
            if engine=="spark" and elapsed>5 and "registered_executor_mib" not in run:
                try:
                    with urlopen("http://127.0.0.1:18080/json/", timeout=2) as res:
                        apps=json.load(res)["activeapps"]
                    if apps:
                        run["registered_executor_mib"]=apps[0]["memoryperexecutor"]
                except OSError:
                    pass
            if exp=="failure" and elapsed>=next_fault_check and "fault" not in run:
                next_fault_check = elapsed + 4
                stage = failure_stage(cid)
                if stage is not None:
                    run["fault"] = dict(seconds=elapsed, stage=stage, worker=WORKERS[-1])
                    docker("stop",containers[WORKERS[-1]])
            if elapsed>=TIMEOUT:
                docker("stop","-t","1",cid)
                timed_out=True
                break
            time.sleep(0.4)
        run["returncode"] = proc.wait()
    run["wall_s"] = time.monotonic()-start
    sample(cgroups,run["cgroups"])
    content = log.read_text(errors="replace")
    oom = any(v["oom_kill"]>0 for v in run["cgroups"].values())
    if engine=="spark":
        # Đọc nhật ký qua master để lấy được sự kiện ngay cả khi driver hoặc worker đã dừng.
        reader = containers["spark-master"]
        run["execution"] = event_metrics(reader,before)
    if engine=="pandas":
        rss = re.findall(r"PROCESS_RSS_KIB=(\d+)",content)
        run["peak_rss_kib"] = int(rss[-1]) if rss else None
    if run["returncode"] or timed_out:
        evidence = []
        if engine == "spark":
            for name in WORKERS:
                stderr = docker("exec", containers[name], "sh", "-c",
                                'for f in "$SPARK_HOME"/work/app-*/*/stderr; do test ! -f "$f" || tail -80 "$f"; done',
                                check=False)
                evidence.extend(f"{name}: {line}" for line in stderr.splitlines()
                                if any(marker in line for marker in ("OutOfMemory", "Java heap space", "Killed", "Exception")))
            run["worker_errors"] = evidence[-20:]
        status = "timeout" if timed_out else "cgroup_oom" if oom else "startup_rejected" if any(
            s in content for s in ["INVALID_DRIVER_MEMORY","INVALID_EXECUTOR_MEMORY","must be at least"]) else (
            "java_heap_oom" if "Java heap space" in content or any("Java heap space" in e for e in evidence) else "failed")
        if run["returncode"] == 139 and status == "failed":
            status = "sigsegv"
        run.update(status=status, error=content[-6000:], failure_stage=run.get("execution",{}).get("last_job_description")
                   or next((line for line in reversed(content.splitlines()) if line.startswith(("decode ","reload hourly","sort hourly"))),"startup"))
    else:
        if engine=="spark":
            report=json.loads(fs.cat_file(prefix+"/metrics/run_report.json"))
            times=report["timings_sec"]
            data=dict(rows=report["clean_hourly"]["spine_rows"],episodes=report["episodes"]["episode_count"],
                      pm25_mean=report["clean_hourly"]["vn_mean_pm25_unrounded"])
            raw=report["raw_input"]
            raw_rows=raw["pm25_raw_rows"]+raw["weather_raw_rows"]
            processing=times["total_processing_before_audit"]
        else:
            report=json.loads(next(line for line in reversed(content.splitlines()) if line.startswith('{"months"')))
            times=dict(**report["timings_sec"],quality_audit=None)
            data=dict(rows=report["hourly_rows"],episodes=report["episodes"],pm25_mean=report["pm25_mean_ugm3"])
            raw_rows=report["raw_pm25_rows"]+report["raw_weather_rows"]
            processing=report["wall_sec"]
        diff=abs(data["pm25_mean"]-ref["pm25_mean"])
        matched=data["rows"]==ref["rows"] and data["episodes"]==ref["episodes"] and diff<=1e-10
        run.update(status="ok" if matched else "invalid", verified=bool(matched), output=data, mean_abs_difference=diff,
                   processing_s=processing,timings_sec=times,raw_rows=raw_rows,throughput=raw_rows/processing)
    if run.get("registered_executor_mib") is not None and run["registered_executor_mib"] != cfg["executor_heap_mib"]:
        run.update(status="configuration_error", error="Master registered a different executor heap")
    if exp=="failure" and run["status"]=="ok" and "fault" not in run:
        run.update(status="fault_not_injected",error="No active hourly Parquet stage observed after 60 seconds")
    if run["status"] == "sigsegv" and "convert_column" in content:
        run["failure_stage"] = "PyArrow convert_column while writing hourly Parquet"
    docker("rm","-f",cid)
    return run


def summary(runs):
    out={}
    for engine, level in sorted({(r["engine"],r["level"]) for r in runs}):
        sub=[r for r in runs if (r["engine"],r["level"])==(engine,level)]
        good=[r for r in sub if r["status"]=="ok"]
        cell={"statuses":[r["status"] for r in sub]}
        for key in ("processing_s","throughput"):
            v=[r[key] for r in good]
            if v:
                cell[key]=dict(mean=mean(v),sd=stdev(v) if len(v)>1 else None,minimum=min(v),maximum=max(v))
        out[f"{engine}-{level}"]=cell
    return out


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--experiment",required=True,choices=["scale","memory","failure"])
    parser.add_argument("--local-clean",type=Path,default=ROOT/"docs/data/clean")
    parser.add_argument("--resume", type=Path)
    args=parser.parse_args()
    exp=args.experiment
    key=datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    path=METRICS/f"standalone_{exp}_{key}.json"
    refs={n:reference(args.local_clean,n) for n in (LOADS if exp=="scale" else [36])}
    order=schedule(exp)
    result=dict(id=key,experiment=exp,order=order,local_reference=refs,runs=[],timeout_s=TIMEOUT,
                reference_directory=str(args.local_clean),shuffle_partitions=16,aqe=True)
    if args.resume:
        path=args.resume
        result=json.loads(path.read_text())
        if result["experiment"]!=exp or result["local_reference"]!={str(k):v for k,v in refs.items()}:
            raise ValueError("Experiment or local reference changed")
        if any(r["verified"] is False or r["status"]=="configuration_error" for r in result["runs"]):
            raise ValueError("Previous numerical mismatch")
        order=result["order"]
    def save():
        result["summary"]=summary(result["runs"])
        tmp=path.with_suffix(".tmp")
        tmp.write_text(json.dumps(result,indent=2,allow_nan=False)+"\n")
        tmp.replace(path)
    save()
    print(path,flush=True)
    try:
        done=len(result["runs"])
        for i,(engine,level) in enumerate(order[done:],done+1):
            print(i,engine,level,flush=True)
            r=run_one(exp,i,engine,level,result,refs[level if exp=="scale" else 36])
            result["runs"].append(r)
            save()
            print(r["status"],r.get("processing_s"),flush=True)
            if r["verified"] is False or r["status"]=="configuration_error":
                raise SystemExit("Output mismatch; subsequent experiments must stop")
        if exp=="scale":
            result["ols_seconds_per_million_raw_rows"]={}
            for engine in ("pandas","spark"):
                pts=[(r["raw_rows"]/1e6,r["processing_s"]) for r in result["runs"] if r["engine"]==engine and r["verified"]]
                if len({x for x,y in pts})>=2:
                    result["ols_seconds_per_million_raw_rows"][engine]=np.polyfit(*zip(*pts),1)[0]
            save()
    finally:
        compose("down","--remove-orphans")


if __name__=="__main__":
    main()
