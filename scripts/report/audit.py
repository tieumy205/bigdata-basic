"""Tính lại số liệu báo cáo từ Parquet theo khoảng giờ UTC của lần chạy."""

import argparse
from collections import Counter, defaultdict
import csv
from datetime import date
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq

FIELDS = ("pm25_ugm3", "temp_c", "wind_speed_ms", "rh_pct", "blh_m")
GRID = "VN025_21p25N_105p50E"
DAY = "2025-01-12"


def load_grid(hourly, mask, stats):
    with mask.open(encoding="utf-8", newline="") as source:
        cells = {r["grid_id"]: r for r in csv.DictReader(source) if r["in_vietnam"].lower() == "true"}
    start = pd.Timestamp(stats["start_hour_utc"])
    end = pd.Timestamp(stats["end_hour_utc"])
    hours = pd.date_range(start, end, freq="h")
    shape = (len(cells), len(hours))
    if len(cells) != stats["vn_grid_cells"] or len(cells) * len(hours) != stats["spine_rows"]:
        raise ValueError("Mask or time range disagrees with run_report.json")
    lookup = pa.array(list(cells))
    data = {key: np.empty(shape) for key in FIELDS}
    seen = np.zeros(shape, dtype=bool)
    # Đặt từng giá trị theo khóa để kết quả độc lập với thứ tự tệp, phân vùng và dòng.
    dataset = ds.dataset(hourly, format="parquet")
    for batch in dataset.to_batches(columns=["grid_id", "hour_utc", *FIELDS], use_threads=False):
        ids = pc.index_in(batch["grid_id"], value_set=lookup)
        if ids.null_count or batch["hour_utc"].null_count:
            raise ValueError("Unknown cell or missing timestamp")
        times = batch["hour_utc"].to_numpy()
        col = (times.astype("datetime64[h]") - start.to_datetime64().astype("datetime64[h]")).astype(int)
        row = ids.to_numpy()
        if (np.any(times != times.astype("datetime64[h]")) or np.any(col < 0)
                or np.any(col >= len(hours)) or seen[row, col].any()
                or np.unique(row * len(hours) + col).size != len(col)):
            raise ValueError("Duplicate, unaligned or out-of-range grid hour")
        seen[row, col] = True
        for field in FIELDS:
            data[field][row, col] = batch[field].to_numpy(zero_copy_only=False)
    pm = data["pm25_ugm3"]
    if not seen.all() or np.isfinite(pm).sum() != stats["valid_pm25_rows"]:
        raise ValueError("Incomplete time spine or inconsistent PM2.5 coverage")
    return cells, hours, data


def sensitivity(pm, regions, thresholds, durations):
    results = {}
    for threshold in thresholds:
        counts = {d: dict.fromkeys(sorted(set(regions)), 0) for d in durations}
        for region, series in zip(regions, pm):
            edges = np.flatnonzero(np.diff((series >= threshold).astype(np.int8), prepend=0, append=0))
            lengths = edges[1::2] - edges[::2]
            for duration in durations:
                counts[duration][region] += int(np.count_nonzero(lengths >= duration))
        for duration in durations:
            results[f"{threshold:g}/{duration}"] = counts[duration]
    return results


def p95(values):
    return float(np.nanquantile(values, .95, method="inverted_cdf"))


def summarize(data, index):
    result = {key: float(np.nanmean(column[index])) for key, column in data.items()}
    result["n"] = int(np.isfinite(data["pm25_ugm3"][index]).sum())
    return result


def chapter6(hourly, stats, hours, data, counts):
    years, monthly = {}, {}
    pm = data["pm25_ugm3"]
    for year in hours.year.unique():
        idx = (slice(None), hours.year == year)
        values = pm[idx]
        years[str(year)] = [values.size, float(np.nanmean(values)), float(np.nanmedian(values)),
                            p95(values), *[float(np.nanmean(data[k][idx]))
                                           for k in ("temp_c", "wind_speed_ms", "blh_m")]]
    for month in sorted(hours.month.unique()):
        monthly[str(month)] = [float(np.nanmean(data[k][:, hours.month == month]))
                               for k in ("pm25_ugm3", "blh_m")]
    return {
        "input": str(hourly),
        "period_utc": f"{stats['start_hour_utc']} through {stats['end_hour_utc']}",
        "years_fields": ["grid_hours", "mean_pm25_ugm3", "median_pm25_ugm3",
                         "nearest_rank_p95_pm25_ugm3", "mean_temp_c", "mean_wind_speed_ms", "mean_blh_m"],
        "monthly_fields": ["mean_valid_pm25_ugm3", "mean_blh_m"],
        "episodes_by_region_keys": "threshold_ugm3/min_hours; runs counted separately per grid_id over contiguous UTC hours",
        "years": years, "monthly": monthly, "episodes_by_region": counts,
    }


def spatial_events(episodes, grid_regions):
    by_coordinate = defaultdict(list)
    days = defaultdict(set)
    counts = Counter()
    label_mismatches = Counter()
    for i, record in enumerate(episodes):
        lat, lon = (round(4 * float(record[key])) for key in ("lat", "lon"))
        start, end = record["start_hour_vn"], record["end_hour_vn"]
        by_coordinate[lat, lon].append((start, end, i))
        first, last = (date.fromisoformat(value[:10]).toordinal() for value in (start, end))
        region = grid_regions[record["grid_id"]]
        counts[region] += 1
        if region != record["region_name"]:
            label_mismatches[record["region_name"], region] += 1
        days[region].update(range(first, last + 1))

    parent = list(range(len(episodes)))

    def root(i):
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    for spans in by_coordinate.values():
        spans.sort()
        if any(a[1] >= b[0] for a, b in zip(spans, spans[1:])):
            raise ValueError("Overlapping episodes within the same cell")
    for (lat, lon), spans in by_coordinate.items():
        for dlat, dlon in ((0, 1), (1, -1), (1, 0), (1, 1)):
            neighbors = by_coordinate.get((lat + dlat, lon + dlon), [])
            left = right = 0
            while left < len(spans) and right < len(neighbors):
                a_start, a_end, a_index = spans[left]
                b_start, b_end, b_index = neighbors[right]
                if max(a_start, b_start) <= min(a_end, b_end):
                    parent[root(a_index)] = root(b_index)
                if a_end <= b_end:
                    left += 1
                else:
                    right += 1
    sizes = Counter(root(i) for i in range(len(episodes)))
    top = sorted(range(len(episodes)), key=lambda i: (
        -int(episodes[i]["duration_hours"]), -float(episodes[i]["max_pm25_ugm3"]), episodes[i]["grid_id"]
    ))[:6]
    return {
        "days_by_region_vn": {name: len(items) for name, items in sorted(days.items())},
        "days_nationwide_vn": len(set().union(*days.values())),
        "connected_events": len(sizes), "largest_event_cell_episodes": max(sizes.values(), default=0),
        "top_six_same_component": len({root(i) for i in top}) == 1,
        "cell_episodes": len(episodes),
        "episode_counts_by_region": dict(sorted(counts.items())),
        "normalized_region_labels": [
            {"original_label": original, "mask_label": canonical, "episodes": count}
            for (original, canonical), count in sorted(label_mismatches.items())
        ],
    }


def chapter7(cells, hours, data, episodes, spatial):
    pm = data["pm25_ugm3"]
    result = {"bin": {}, "spatial": spatial}
    bounds = [-np.inf, 25., 50., 100., np.inf]
    for low, high in zip(bounds, bounds[1:]):
        idx = (pm >= low) & (pm < high)
        if idx.any():
            result["bin"][f"[{low}, {high})"] = summarize(data, idx)
    for field in ("region_name", "province_name"):
        names = np.array([cell[field].strip() for cell in cells.values()])
        result[field] = {}
        for name in sorted(set(names)):
            idx = names == name
            group = summarize(data, idx)
            if field == "region_name":
                group["p95"] = p95(pm[idx])
                group["max"] = max((ep["duration_hours"] for ep in episodes
                                    if cells[ep["grid_id"]][field].strip() == name), default=0)
            result[field][name] = group
    result["hanoi_daily_vn"] = {}
    if GRID in cells:
        row = list(cells).index(GRID)
        local = hours.tz_convert("Asia/Ho_Chi_Minh")
        jan = (local.year == 2025) & (local.month == 1)
        if jan.any():
            for key in ("pm25_ugm3", "blh_m"):
                series = pd.Series(data[key][row, jan], index=local[jan])
                result["hanoi_daily_vn"][key] = series.resample("D").mean().tolist()
    result["top"] = sorted(episodes, key=lambda r: (
        -r["duration_hours"], -r["max_pm25_ugm3"], r["grid_id"]))[:6]
    return result


def raw_example(files, decode, columns):
    first_hour = pd.Timestamp(f"{DAY}T09:00Z")
    last_hour = pd.Timestamp(f"{DAY}T10:00Z")
    for path in sorted(files):
        batch = pa.record_batch([pa.array([str(path)])], names=["file_path"])
        selected = []
        for records in decode(iter([batch])):
            frame = records.to_pandas(use_threads=False)
            selected.append(frame.loc[
                frame["lat"].eq(21.25) & frame["lon"].eq(105.50) & frame["hour_utc"].between(first_hour, last_hour),
                columns,
            ])
        frame = pd.concat(selected)
        if len(frame) == 2:
            return {"file": str(path), "rows": frame.to_dict(orient="records")}
    raise ValueError("The example hours were not present in a single source file")


def trace(hourly, raw):
    from pm25_pipeline.readers import read_era5_batches, read_geos_batches

    clean = pq.read_table(hourly / "year=2025/month=1", filters=[("grid_id", "=", GRID)],
                          use_threads=False).to_pandas()
    clean["hour_utc"] = pd.to_datetime(clean["hour_utc"], utc=True)
    clean = clean.loc[clean.hour_utc.between(f"{DAY}T09:00Z", f"{DAY}T10:00Z")].sort_values("hour_utc")
    if len(clean) != 2:
        raise ValueError("Missing Hanoi example hours in clean Parquet")
    return {
        "grid": GRID, "lat": 21.25, "lon": 105.50,
        "geos_cf": raw_example((raw / "geos_cf/2025-01").glob("*.dods"), read_geos_batches,
                               ["raw_time_utc", "hour_utc", "pm25_raw_ugm3"]),
        "era5": raw_example((raw / "era5/2025-01").glob("*.h5"), read_era5_batches,
                            ["hour_utc", "t2m_k", "d2m_k", "u10_ms", "v10_ms", "blh_m"]),
        "clean": clean[["grid_id", "hour_utc", "hour_vn", *FIELDS, "wind_dir_deg",
                        "is_missing_pm25", "is_missing_weather"]].to_dict(orient="records"),
    }


def spark_sweep(hourly, counts):
    from pm25_pipeline.cli import create_spark_session
    from pm25_pipeline.config import PipelineConfig
    from pm25_pipeline.episodes import detect_high_pm25_episodes

    spark = create_spark_session(PipelineConfig(spark_master="local[4]", shuffle_partitions=16))
    try:
        frame = spark.read.parquet(str(hourly))
        for key, by_region in counts.items():
            threshold, duration = key.split("/")
            actual = detect_high_pm25_episodes(frame, float(threshold), int(duration)).count()
            if actual != sum(by_region.values()):
                raise ValueError(f"Spark sensitivity mismatch at {key}: {actual}")
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--clean-dir", type=Path, default=Path("docs/data/clean"))
    parser.add_argument("--mask", type=Path, default=Path("docs/data/reference/vn_grid_mask.csv"))
    parser.add_argument("--output-dir", type=Path, help="Default: <clean-dir>/metrics/audit")
    parser.add_argument("--trace-raw", type=Path, help="Also trace January 2025 Hanoi records from this raw directory")
    parser.add_argument("--threshold", type=float, nargs="+", default=[50, 75, 100, 150])
    parser.add_argument("--min-hours", type=int, nargs="+", default=[6, 12, 24])
    parser.add_argument("--spark-sweep", action="store_true", help="Also verify every threshold with Spark")
    parser.add_argument("--summary-only", action="store_true", help="Print run metrics and top episodes without writing")
    parser.add_argument("--top-n", type=int, default=10)
    args = parser.parse_args()
    clean = args.clean_dir
    run = json.loads((clean / "metrics/run_report.json").read_text())
    stats = run["clean_hourly"]
    episodes = pq.read_table(clean / "high_pm25_episodes.parquet").drop(["start_hour_utc", "end_hour_utc"])
    if args.summary_only:
        print(json.dumps(run, indent=2, ensure_ascii=False))
        print(episodes.sort_by([("duration_hours", "descending"), ("max_pm25_ugm3", "descending"),
                                ("grid_id", "ascending")]).slice(0, args.top_n).to_pandas().to_string(index=False))
        return
    hourly = clean / "hourly_pm25_weather.parquet"
    cells, hours, data = load_grid(hourly, args.mask, stats)
    regions = {key: cell["region_name"].strip() for key, cell in cells.items()}
    pm = data["pm25_ugm3"]
    counts = sensitivity(pm, list(regions.values()), args.threshold, args.min_hours)
    episodes = episodes.to_pylist()
    spatial = spatial_events(episodes, regions)
    cfg = run["config"]
    threshold, duration = cfg["episode_threshold_ugm3"], cfg["episode_min_hours"]
    ref = f"{threshold:g}/{duration}"
    baseline = counts.get(ref) or sensitivity(pm, list(regions.values()), [threshold], [duration])[ref]
    if (len(episodes) != run["episodes"]["episode_count"]
            or Counter(baseline) != Counter(spatial["episode_counts_by_region"])):
        raise ValueError("Episode counts disagree with the hourly data or run report")
    months = len(set(zip(hours.year, hours.month)))
    outputs = {
        f"report_ch6_{months}m": chapter6(hourly, stats, hours, data, counts),
        f"chapter7_{months}m": chapter7(cells, hours, data, episodes, spatial),
    }
    if args.trace_raw:
        outputs["trace_hanoi"] = trace(hourly, args.trace_raw)
    if args.spark_sweep:
        spark_sweep(hourly, counts)
    out = args.output_dir or clean / "metrics/audit"
    out.mkdir(exist_ok=True, parents=True)
    for name, payload in outputs.items():
        (out / f"{name}.json").write_text(json.dumps(payload, default=str, ensure_ascii=False,
                                                    allow_nan=False, indent=2) + "\n", encoding="utf-8")
    print(f"{months} months, {pm.size} rows, {len(episodes)} episodes, {len(counts)} scenarios -> {out}")


if __name__ == "__main__":
    main()
