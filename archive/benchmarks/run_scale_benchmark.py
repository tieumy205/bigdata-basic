#!/usr/bin/env python3
"""Đo Spark với các kỳ 1, 6, 12 tháng và tổng hợp số liệu cho báo cáo.

Mốc 36 tháng dùng kết quả của lần chạy toàn kỳ đã lưu trước đó.
"""

import json
from pathlib import Path
import shutil
import tempfile

from pyspark.sql import functions as F

from pm25_pipeline.cli import create_spark_session, run_pipeline
from pm25_pipeline.config import PipelineConfig


def dir_size_mb(base: Path, months: list[str] | None) -> float:
    total = 0
    if months is None:
        for p in base.rglob("*"):
            if p.is_file():
                total += p.stat().st_size
    else:
        for m in months:
            mdir = base / m
            if mdir.exists():
                for p in mdir.rglob("*"):
                    if p.is_file():
                        total += p.stat().st_size
    return round(total / (1024 * 1024), 2)


def run_scale_levels() -> list[dict]:
    levels = [
        ("1 tháng (2025-01)", ["2025-01"], 16),
        ("6 tháng (2025-01..06)", [f"2025-{m:02d}" for m in range(1, 7)], 24),
        ("12 tháng (2025-01..12)", [f"2025-{m:02d}" for m in range(1, 13)], 32),
    ]
    results = []
    raw_geos = Path("docs/data/raw/geos_cf")
    raw_era5 = Path("docs/data/raw/era5")

    for label, months, parts in levels:
        tmp_clean = Path(tempfile.mkdtemp(prefix="pm25_bench_"))
        try:
            cfg = PipelineConfig(
                raw_geos_dir=raw_geos,
                raw_era5_dir=raw_era5,
                vn_mask_path=Path("docs/data/reference/vn_grid_mask.csv"),
                clean_dir=tmp_clean,
                months=tuple(months),
                episode_threshold_ugm3=100.0,
                episode_min_hours=12,
                shuffle_partitions=parts,
            )
            print(f"\n>>> Running scale benchmark: {label} ...", flush=True)
            m = run_pipeline(cfg)
            raw_rows = m["raw_input"]["pm25_raw_rows"] + m["raw_input"]["weather_raw_rows"]
            raw_mb = round(dir_size_mb(raw_geos, months) + dir_size_mb(raw_era5, months), 2)
            total_s = m["timings_sec"]["total_pipeline"]
            proc_s = m["timings_sec"]["total_processing_before_audit"]
            results.append(
                {
                    "label": label,
                    "n_months": len(months),
                    "shuffle_partitions": parts,
                    "raw_total_rows": raw_rows,
                    "raw_disk_mb": raw_mb,
                    "clean_hourly_rows": m["clean_hourly"]["spine_rows"],
                    "episodes": m["episodes"]["episode_count"],
                    "processing_sec": proc_s,
                    "total_sec": total_s,
                    "throughput_raw_rows_per_sec": round(raw_rows / total_s, 1),
                    "timings_sec": m["timings_sec"],
                }
            )
        finally:
            shutil.rmtree(tmp_clean, ignore_errors=True)

    full_report = json.loads(Path("docs/data/clean/metrics/run_report.json").read_text(encoding="utf-8"))
    raw_rows_36 = full_report["raw_input"]["pm25_raw_rows"] + full_report["raw_input"]["weather_raw_rows"]
    raw_mb_36 = round(dir_size_mb(raw_geos, None) + dir_size_mb(raw_era5, None), 2)
    total_s_36 = full_report["timings_sec"]["total_pipeline"]
    proc_s_36 = full_report["timings_sec"]["total_processing_before_audit"]
    results.append(
        {
            "label": "36 tháng (2023-01..2025-12)",
            "n_months": 36,
            "shuffle_partitions": full_report["config"]["shuffle_partitions"],
            "raw_total_rows": raw_rows_36,
            "raw_disk_mb": raw_mb_36,
            "clean_hourly_rows": full_report["clean_hourly"]["spine_rows"],
            "episodes": full_report["episodes"]["episode_count"],
            "processing_sec": proc_s_36,
            "total_sec": total_s_36,
            "throughput_raw_rows_per_sec": round(raw_rows_36 / total_s_36, 1),
            "timings_sec": full_report["timings_sec"],
        }
    )

    out_path = Path("docs/data/clean/metrics/scale_benchmark.json")
    out_path.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
    return results


def extract_36m_summary() -> dict:
    cfg = PipelineConfig(app_name="Vietnam-PM25-36m-Summary")
    spark = create_spark_session(cfg)
    try:
        hr = spark.read.parquet("docs/data/clean/hourly_pm25_weather.parquet")
        ep = spark.read.parquet("docs/data/clean/high_pm25_episodes.parquet")

        by_year = [
            row.asDict()
            for row in hr.groupBy("year")
            .agg(
                F.count("*").alias("rows"),
                F.round(F.avg("pm25_ugm3"), 2).alias("mean_pm25"),
                F.round(F.expr("percentile_approx(pm25_ugm3, 0.50)"), 2).alias("median_pm25"),
                F.round(F.expr("percentile_approx(pm25_ugm3, 0.95)"), 2).alias("p95_pm25"),
                F.round(F.max("pm25_ugm3"), 2).alias("max_pm25"),
                F.round(F.avg("temp_c"), 2).alias("mean_temp_c"),
                F.round(F.avg("wind_speed_ms"), 2).alias("mean_wind_ms"),
                F.round(F.avg("blh_m"), 1).alias("mean_blh_m"),
            )
            .orderBy("year")
            .collect()
        ]

        ep_by_region = ep.groupBy("region_name").agg(
            F.count("*").alias("episode_count"),
            F.max("duration_hours").alias("max_duration_h"),
        )
        by_region = [
            row.asDict()
            for row in hr.groupBy("region_name")
            .agg(
                F.countDistinct("grid_id").alias("cells"),
                F.round(F.avg("pm25_ugm3"), 2).alias("mean_pm25"),
                F.round(F.expr("percentile_approx(pm25_ugm3, 0.95)"), 2).alias("p95_pm25"),
                F.round(F.avg("temp_c"), 2).alias("mean_temp_c"),
                F.round(F.avg("wind_speed_ms"), 2).alias("mean_wind_ms"),
                F.round(F.avg("blh_m"), 1).alias("mean_blh_m"),
            )
            .join(ep_by_region, on="region_name", how="left")
            .fillna({"episode_count": 0, "max_duration_h": 0})
            .orderBy(F.desc("mean_pm25"))
            .collect()
        ]

        by_month = [
            row.asDict()
            for row in hr.groupBy("month")
            .agg(
                F.round(F.avg("pm25_ugm3"), 2).alias("mean_pm25"),
                F.round(F.avg("temp_c"), 2).alias("mean_temp_c"),
                F.round(F.avg("wind_speed_ms"), 2).alias("mean_wind_ms"),
                F.round(F.avg("rh_pct"), 1).alias("mean_rh_pct"),
                F.round(F.avg("blh_m"), 1).alias("mean_blh_m"),
            )
            .orderBy("month")
            .collect()
        ]

        bins_df = hr.withColumn(
            "pm25_bin",
            F.when(F.col("pm25_ugm3") < 25.0, "1_Low (<25)")
            .when(F.col("pm25_ugm3") < 50.0, "2_Moderate (25-50)")
            .when(F.col("pm25_ugm3") < 100.0, "3_High (50-100)")
            .otherwise("4_VeryHigh (>=100)"),
        )
        total_rows = hr.count()
        by_bin = [
            row.asDict()
            for row in bins_df.groupBy("pm25_bin")
            .agg(
                F.count("*").alias("rows"),
                F.round(F.count("*") / F.lit(float(total_rows)) * 100.0, 2).alias("pct"),
                F.round(F.avg("temp_c"), 2).alias("mean_temp_c"),
                F.round(F.avg("wind_speed_ms"), 2).alias("mean_wind_ms"),
                F.round(F.avg("rh_pct"), 1).alias("mean_rh_pct"),
                F.round(F.avg("blh_m"), 1).alias("mean_blh_m"),
            )
            .orderBy("pm25_bin")
            .collect()
        ]

        prov_all = (
            hr.groupBy("province_name", "region_name")
            .agg(
                F.countDistinct("grid_id").alias("cells"),
                F.round(F.avg("pm25_ugm3"), 2).alias("mean_pm25"),
                F.round(F.expr("percentile_approx(pm25_ugm3, 0.95)"), 2).alias("p95_pm25"),
                F.round(F.max("pm25_ugm3"), 2).alias("max_pm25"),
            )
            .orderBy(F.desc("mean_pm25"))
            .collect()
        )
        top_provinces = [r.asDict() for r in prov_all[:10]]
        bottom_provinces = [r.asDict() for r in prov_all[-5:]]

        summary = {
            "by_year": by_year,
            "by_region": by_region,
            "by_month_seasonality": by_month,
            "by_pm25_bin": by_bin,
            "top_10_provinces": top_provinces,
            "bottom_5_provinces": bottom_provinces,
        }
        out_path = Path("docs/data/clean/metrics/summary_36m.json")
        out_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
        return summary
    finally:
        spark.stop()


def main() -> None:
    report = json.loads(Path("docs/data/clean/metrics/run_report.json").read_text())
    hourly = report["clean_hourly"]
    expected = {f"{year}-{month:02d}" for year in range(2023, 2026) for month in range(1, 13)}
    if (hourly["start_hour_utc"] != "2023-01-01T00:00:00Z"
            or hourly["end_hour_utc"] != "2025-12-31T23:00:00Z"
            or any({p.name for p in Path("docs/data/raw", source).iterdir() if p.is_dir()} != expected
                   for source in ("era5", "geos_cf"))):
        raise SystemExit("Archive benchmark requires isolated 2023-2025 raw and clean data.")
    bench = run_scale_levels()
    summary = extract_36m_summary()

    print("\n=== SCALE BENCHMARK (1m -> 6m -> 12m -> 36m) ===")
    for b in bench:
        print(
            f"  {b['label']:28s} | raw={b['raw_total_rows']:10,d} ({b['raw_disk_mb']:6.1f} MB) | "
            f"clean={b['clean_hourly_rows']:10,d} | eps={b['episodes']:6,d} | "
            f"proc={b['processing_sec']:6.2f}s | total={b['total_sec']:6.2f}s | "
            f"throughput={b['throughput_raw_rows_per_sec']:9,.1f} rows/s"
        )

    print("\n=== 36-MONTH METEOROLOGY BY PM2.5 BIN (11.92M rows) ===")
    for r in summary["by_pm25_bin"]:
        print(
            f"  {r['pm25_bin']:20s}: {r['rows']:10,d} ({r['pct']:5.2f}%) | "
            f"T={r['mean_temp_c']:5.2f}C | W={r['mean_wind_ms']:4.2f}m/s | "
            f"RH={r['mean_rh_pct']:4.1f}% | BLH={r['mean_blh_m']:6.1f}m"
        )

    print("\n=== 36-MONTH SUMMARY BY REGION ===")
    for r in summary["by_region"]:
        print(
            f"  {r['region_name']:38s} ({r['cells']:3d} ô): mean={r['mean_pm25']:5.2f}, p95={r['p95_pm25']:6.2f} | "
            f"eps={r['episode_count']:6,d} (max={r['max_duration_h']:3d}h) | BLH={r['mean_blh_m']:5.1f}m"
        )


if __name__ == "__main__":
    main()
