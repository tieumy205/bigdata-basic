"""Đo thời gian xử lý dữ liệu bằng Pandas đơn luồng để đối chiếu với Spark."""

from contextlib import nullcontext
import argparse
import faulthandler
import json
import os
from pathlib import Path
import resource
import subprocess
import sys
import tempfile
import time

for variable in ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS", "NUMEXPR_NUM_THREADS"):
    os.environ[variable] = "1"

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from pm25_pipeline.config import PipelineConfig
from pm25_pipeline.storage import s3
from pm25_pipeline.readers import _resolve_month_files, read_era5_batches, read_geos_batches

KEY = ["grid_id", "hour_utc"]
WEATHER = ["temp_c", "dewpoint_c", "rh_pct", "wind_speed_ms", "wind_dir_deg", "blh_m"]
BASE = Path("docs/data/clean")
EPISODE_MEANS = ["pm25_ugm3", "temp_c", "wind_speed_ms", "rh_pct", "blh_m"]
TIMEZONE = "Asia/Ho_Chi_Minh"


def decode(config, month, mask):
    sources = (
        (read_geos_batches, config.raw_geos_dir, ("*.dods", "*.dods.txt")),
        (read_era5_batches, config.raw_era5_dir, ("*.h5",)),
    )
    for reader, directory, patterns in sources:
        files = _resolve_month_files(directory, patterns, [month])
        inputs = pa.RecordBatch.from_arrays([pa.array(files)], names=["file_path"])
        parts, raw_rows = [], 0
        for batch in reader(iter([inputs])):
            raw_rows += batch.num_rows
            frame = batch.to_pandas(use_threads=False)
            frame[["lat", "lon"]] = frame[["lat", "lon"]].round(2)
            parts.append(frame.merge(mask[["lat", "lon", "grid_id"]], on=["lat", "lon"]))
        yield pd.concat(parts, ignore_index=True), raw_rows


def clean_month(pm, weather, mask, sentinel_cutoff):
    valid = pm["pm25_raw_ugm3"].ge(0) & pm["pm25_raw_ugm3"].lt(sentinel_cutoff)
    pm["pm25_ugm3"] = pm["pm25_raw_ugm3"].where(valid)
    pm = pm.groupby(KEY, sort=False)["pm25_ugm3"].agg(pm25_ugm3="mean", valid_pm25_count="count")

    for raw, clean in [("t2m_k", "temp_c"), ("d2m_k", "dewpoint_c")]:
        weather[clean] = weather[raw].where(weather[raw].between(180, 340)) - 273.15
    temp, dew = weather["temp_c"], weather["dewpoint_c"]
    weather["rh_pct"] = (100 * np.exp(17.625 * dew / (243.04 + dew))
                         / np.exp(17.625 * temp / (243.04 + temp))).clip(0, 100)
    u, v = weather["u10_ms"], weather["v10_ms"]
    weather["wind_speed_ms"] = np.sqrt(u * u + v * v)
    weather["wind_dir_deg"] = (180 + np.degrees(np.arctan2(u, v))) % 360
    weather["blh_m"] = weather["blh_m"].where(weather["blh_m"].ge(0))
    weather = weather.groupby(KEY, sort=False).agg(
        {column: "first" if column == "wind_dir_deg" else "mean" for column in WEATHER}
    )

    start = min(frame.index.get_level_values("hour_utc").min() for frame in (pm, weather))
    end = max(frame.index.get_level_values("hour_utc").max() for frame in (pm, weather))
    hours = pd.date_range(start, end, freq="h")
    spine = pd.MultiIndex.from_product([mask["grid_id"], hours], names=KEY)
    hourly = pm.reindex(spine).join(weather).reset_index().merge(mask, on="grid_id")
    hourly["valid_pm25_count"] = hourly["valid_pm25_count"].fillna(0).astype("int32")
    hourly["is_missing_pm25"] = hourly["pm25_ugm3"].isna()
    hourly["is_missing_weather"] = hourly[["temp_c", "wind_speed_ms", "blh_m"]].isna().any(axis=1)
    hourly["hour_vn"] = hourly["hour_utc"].dt.tz_convert(TIMEZONE).dt.strftime("%Y-%m-%dT%H:%M:%S+07:00")
    return hourly


def detect_episodes(hourly, config):
    hourly = hourly.sort_values(KEY, ignore_index=True)
    high = hourly["pm25_ugm3"].ge(config.episode_threshold_ugm3)
    same_grid = hourly["grid_id"].eq(hourly["grid_id"].shift())
    runs = (high & (~high.shift(fill_value=False) | ~same_grid)).cumsum()
    missing = hourly["is_missing_pm25"]
    touches_missing = ((same_grid & missing.shift(fill_value=False))
                       | (same_grid.shift(-1, fill_value=False) & missing.shift(-1, fill_value=False)))
    hourly = hourly.loc[high].assign(run=runs[high], touch_missing_boundary=touches_missing[high])
    episodes = hourly.groupby("run", sort=False).agg(
        grid_id=("grid_id", "first"),
        start_hour_utc=("hour_utc", "min"),
        end_hour_utc=("hour_utc", "max"),
        duration_hours=("hour_utc", "size"),
        max_pm25_ugm3=("pm25_ugm3", "max"),
        touch_missing_boundary=("touch_missing_boundary", "max"),
        **{f"mean_{column}": (column, "mean") for column in EPISODE_MEANS},
    )
    episodes = episodes.loc[episodes["duration_hours"].ge(config.episode_min_hours)].copy()
    for column in ("start", "end"):
        episodes[f"{column}_hour_vn"] = (
            episodes[f"{column}_hour_utc"].dt.tz_convert(TIMEZONE).dt.strftime("%Y-%m-%dT%H:%M:%S+07:00")
        )
    episodes["episode_id"] = episodes["grid_id"].astype(str) + episodes["start_hour_utc"].dt.strftime("_%Y%m%dT%HZ")
    decimals = {f"mean_{column}": 1 if column == "blh_m" else 3 for column in EPISODE_MEANS}
    return episodes.round({"max_pm25_ugm3": 3, **decimals}).sort_values(
        ["duration_hours", "max_pm25_ugm3", "grid_id"], ascending=[False, False, True]
    )


def month_keys(months):
    years = range(2023, 2026) if months == 36 else (2025,)
    return [(year, month) for year in years for month in range(1, min(months, 12) + 1)]


def run(months, *, periods=None, output_prefix=None, decoder=decode):
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    config = PipelineConfig()
    t0 = time.perf_counter_ns()
    if output_prefix:
        config = PipelineConfig(raw_geos_dir="s3://raw/raw/geos_cf", raw_era5_dir="s3://raw/raw/era5")
    source = s3().open("raw/reference/vn_grid_mask.csv", "rb") if output_prefix else nullcontext(config.vn_mask_path)
    with source as mask_input:
        mask = pd.read_csv(mask_input, usecols=["lat", "lon", "grid_id", "in_vietnam", "province_name", "region_name"])
    mask = mask.loc[mask.pop("in_vietnam")].copy()
    mask[["lat", "lon"]] = mask[["lat", "lon"]].round(2)
    mask = mask.drop_duplicates(["lat", "lon"])
    for column in ["province_name", "region_name"]:
        mask[column] = mask[column].str.strip()
    raw_pm_rows = raw_weather_rows = 0
    timings = {"init_readers_and_mask": (time.perf_counter_ns() - t0) / 1e9}
    hourly_start = time.perf_counter()
    target = nullcontext(output_prefix) if output_prefix else tempfile.TemporaryDirectory(prefix="pm25-pandas-")
    with target as output:
        def file(name, mode):
            if output_prefix:
                return s3().open(output_prefix + "/" + name, mode)
            return nullcontext(Path(output) / name)
        names = []
        for year, month in periods or month_keys(months):
            print(f"decode {year}-{month:02d}", file=sys.stderr, flush=True)
            (pm, n_pm), (weather, n_weather) = decoder(config, f"{year}-{month:02d}", mask)
            raw_pm_rows += n_pm
            raw_weather_rows += n_weather
            hourly = clean_month(pm, weather, mask, config.pm25_sentinel_cutoff)
            names.append(f"hourly-{year}-{month:02d}.parquet")
            with file(names[-1], "wb") as dest:
                hourly.to_parquet(dest, index=False, use_dictionary=True)
            del pm, weather, hourly
        print("reload hourly for episode detection", file=sys.stderr, flush=True)
        # Chỉ đọc lại các cột cần cho việc xác định đợt và kiểm tra kết quả.
        timings["clean_mask_join_and_write_hourly"] = time.perf_counter() - hourly_start
        episode_start = time.perf_counter()
        frames = []
        for name in names:
            with file(name, "rb") as hourly_file:
                frames.append(pd.read_parquet(hourly_file, columns=KEY + EPISODE_MEANS + ["is_missing_pm25"], use_threads=False))
        hourly = pd.concat(frames, ignore_index=True)
        del frames
        hourly["grid_id"] = hourly["grid_id"].astype("category")
        rows = len(hourly)
        pm_mean = float(hourly["pm25_ugm3"].mean())
        print("sort hourly and detect/grid-aggregate episodes", file=sys.stderr, flush=True)
        episodes = detect_episodes(hourly, config).merge(mask, on="grid_id")
        with file("episodes.parquet", "wb") as dest:
            episodes.to_parquet(dest, index=False)
        with file("episodes.csv", "wb") as dest:
            episodes.to_csv(dest, index=False)
        timings["detect_and_write_episodes"] = time.perf_counter() - episode_start
        elapsed = (time.perf_counter_ns() - t0) / 1_000_000_000
        peak_kib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return {
        "months": months, "status": "ok", "raw_pm25_rows": raw_pm_rows, "raw_weather_rows": raw_weather_rows,
        "hourly_rows": rows, "pm25_mean_ugm3": pm_mean, "episodes": len(episodes),
        "timings_sec": timings, "wall_sec": elapsed, "peak_rss_kib": peak_kib,
    }


def compare_to_spark(result, *, periods=None):
    if result["status"] != "ok":
        return
    count, valid, total = 0, 0, 0.0
    for year, month in periods or month_keys(result["months"]):
        series = pq.read_table(
            BASE / "hourly_pm25_weather.parquet" / f"year={year}" / f"month={month}",
            columns=["pm25_ugm3"], use_threads=False,
        ).column(0).to_numpy()
        count += len(series)
        valid += int(np.count_nonzero(~np.isnan(series)))
        total += float(np.nansum(series))
    spark_mean = total / valid
    result.update(spark_hourly_rows=count, spark_pm25_mean_ugm3=spark_mean)
    result["pm25_mean_abs_difference"] = abs(result["pm25_mean_ugm3"] - spark_mean)
    result["matches_spark"] = result["hourly_rows"] == count and result["pm25_mean_abs_difference"] <= 1e-10


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker-months", type=int, choices=(1, 6, 12, 36))
    parser.add_argument("--compare", action="store_true")
    parser.add_argument("--s3-output-prefix")
    parser.add_argument("--periods", nargs="+", help="Explicit YYYY-MM values in chronological order")
    args = parser.parse_args()
    if args.s3_output_prefix:
        faulthandler.enable()
        periods = [tuple(map(int, period.split("-"))) for period in args.periods]
        print(json.dumps(run(len(periods), periods=periods, output_prefix=args.s3_output_prefix), allow_nan=False))
        return
    if args.worker_months:
        result = run(args.worker_months)
        if args.compare:
            compare_to_spark(result)
        print(json.dumps(result, allow_nan=False))
        return
    results = []
    for months in (1, 6, 12):
        t0 = time.perf_counter()
        try:
            child = subprocess.run(
                [sys.executable, __file__, "--worker-months", str(months)],
                check=False, capture_output=True, text=True, timeout=900,
            )
            if child.returncode:
                print(child.stderr, file=sys.stderr)
                result = {"months": months, "status": "failed", "returncode": child.returncode,
                          "wall_sec": time.perf_counter() - t0}
            else:
                result = json.loads(child.stdout)
        except subprocess.TimeoutExpired:
            result = {"months": months, "status": "timeout", "wall_sec": time.perf_counter() - t0}
        compare_to_spark(result)
        results.append(result)
        path = BASE / "metrics" / "pandas_baseline.json"
        path.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
        print(result, flush=True)


if __name__ == "__main__":
    main()
