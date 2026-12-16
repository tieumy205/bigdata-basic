"""Kiểm toán chất lượng dữ liệu và ghi báo cáo của từng lần chạy."""

import json
from pathlib import Path
from typing import Any

from pm25_pipeline.storage import s3
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def compute_longest_missing_gap(hourly_df: DataFrame) -> int:
    """Trả về số giờ thiếu PM2.5 liên tiếp dài nhất trên một ô, hoặc 0 nếu đủ dữ liệu."""
    w_ord = Window.partitionBy("grid_id").orderBy("hour_utc")
    w_cum = w_ord.rowsBetween(Window.unboundedPreceding, Window.currentRow)

    gaps = (
        hourly_df.select("grid_id", "hour_utc", "is_missing_pm25")
        .withColumn("prev_miss", F.lag("is_missing_pm25", 1, False).over(w_ord))
        .withColumn(
            "new_gap",
            F.when(F.col("is_missing_pm25") & (~F.col("prev_miss")), F.lit(1)).otherwise(F.lit(0)),
        )
        .withColumn("gap_id", F.sum("new_gap").over(w_cum))
        .filter(F.col("is_missing_pm25"))
        .groupBy("grid_id", "gap_id")
        .count()
        .agg(F.max("count").alias("max_gap"))
        .collect()[0]["max_gap"]
    )
    return int(gaps) if gaps is not None else 0


def collect_quality_metrics(
    raw_pm25_df: DataFrame,
    raw_weather_df: DataFrame,
    hourly_df: DataFrame,
    episodes_df: DataFrame,
    sentinel_cutoff: float,
    stage_timings_sec: dict[str, float],
    config_dict: dict[str, Any],
) -> dict[str, Any]:
    """Tổng hợp chất lượng dữ liệu trước và sau xử lý.

    Trả về từ điển gồm cấu hình, thống kê hai nguồn thô, độ phủ của bảng giờ,
    thống kê các đợt PM2.5 cao và thời gian thực hiện từng bước.
    """
    raw_pm_stats = raw_pm25_df.agg(
        F.count("*").alias("raw_rows"),
        F.sum(
            F.when(
                F.col("pm25_raw_ugm3").isNull() | F.isnan("pm25_raw_ugm3"),
                F.lit(1),
            ).otherwise(F.lit(0))
        ).alias("null_or_nan"),
        F.sum(F.when(F.col("pm25_raw_ugm3") < 0.0, F.lit(1)).otherwise(F.lit(0))).alias("negative_rows"),
        F.sum(
            F.when(F.col("pm25_raw_ugm3") >= F.lit(sentinel_cutoff), F.lit(1)).otherwise(F.lit(0))
        ).alias("sentinel_rows"),
        F.avg(
            F.when(
                (F.col("pm25_raw_ugm3") >= 0.0) & (F.col("pm25_raw_ugm3") < F.lit(sentinel_cutoff)),
                F.col("pm25_raw_ugm3"),
            )
        ).alias("bbox_mean_pm25"),
        F.max(
            F.when(
                (F.col("pm25_raw_ugm3") >= 0.0) & (F.col("pm25_raw_ugm3") < F.lit(sentinel_cutoff)),
                F.col("pm25_raw_ugm3"),
            )
        ).alias("bbox_max_pm25"),
    ).collect()[0]

    raw_wx_rows = int(raw_weather_df.count())

    hourly_stats = hourly_df.agg(
        F.count("*").alias("spine_rows"),
        F.countDistinct("grid_id").alias("vn_grid_cells"),
        F.countDistinct("province_name").alias("vn_provinces"),
        F.date_format(F.min("hour_utc"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("start_hour_utc"),
        F.date_format(F.max("hour_utc"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("end_hour_utc"),
        F.sum(F.when(~F.col("is_missing_pm25"), F.lit(1)).otherwise(F.lit(0))).alias("valid_pm25_rows"),
        F.sum(F.when(~F.col("is_missing_weather"), F.lit(1)).otherwise(F.lit(0))).alias("valid_weather_rows"),
        F.sum(
            F.when((~F.col("is_missing_pm25")) & (~F.col("is_missing_weather")), F.lit(1)).otherwise(
                F.lit(0)
            )
        ).alias("joint_valid_rows"),
        F.avg("pm25_ugm3").alias("vn_mean_pm25"),
        F.max("pm25_ugm3").alias("vn_max_pm25"),
    ).collect()[0]

    ep_stats = episodes_df.agg(
        F.count("*").alias("episode_count"),
        F.countDistinct("grid_id").alias("cells_with_episodes"),
        F.max("duration_hours").alias("max_duration_hours"),
        F.avg("duration_hours").alias("mean_duration_hours"),
        F.max("max_pm25_ugm3").alias("peak_episode_pm25"),
    ).collect()[0]

    spine_rows = int(hourly_stats["spine_rows"] or 0)
    valid_pm_rows = int(hourly_stats["valid_pm25_rows"] or 0)
    joint_rows = int(hourly_stats["joint_valid_rows"] or 0)
    longest_gap = compute_longest_missing_gap(hourly_df) if spine_rows > 0 else 0

    return {
        "config": config_dict,
        "raw_input": {
            "pm25_raw_rows": int(raw_pm_stats["raw_rows"] or 0),
            "pm25_null_or_nan": int(raw_pm_stats["null_or_nan"] or 0),
            "pm25_negative_rows": int(raw_pm_stats["negative_rows"] or 0),
            "pm25_sentinel_rows": int(raw_pm_stats["sentinel_rows"] or 0),
            "pm25_bbox_mean_ugm3": round(float(raw_pm_stats["bbox_mean_pm25"] or 0.0), 3),
            "pm25_bbox_max_ugm3": round(float(raw_pm_stats["bbox_max_pm25"] or 0.0), 3),
            "weather_raw_rows": raw_wx_rows,
        },
        "clean_hourly": {
            "spine_rows": spine_rows,
            "vn_grid_cells": int(hourly_stats["vn_grid_cells"] or 0),
            "vn_provinces": int(hourly_stats["vn_provinces"] or 0),
            "start_hour_utc": hourly_stats["start_hour_utc"],
            "end_hour_utc": hourly_stats["end_hour_utc"],
            "valid_pm25_rows": valid_pm_rows,
            "valid_weather_rows": int(hourly_stats["valid_weather_rows"] or 0),
            "joint_valid_rows": joint_rows,
            "pm25_coverage_pct": round(valid_pm_rows / spine_rows * 100.0, 3) if spine_rows else 0.0,
            "weather_join_rate_on_valid_pm25_pct": round(joint_rows / valid_pm_rows * 100.0, 3)
            if valid_pm_rows
            else 0.0,
            "longest_missing_pm25_gap_hours": longest_gap,
            "vn_mean_pm25_unrounded": hourly_stats["vn_mean_pm25"],
            "vn_mean_pm25_ugm3": round(float(hourly_stats["vn_mean_pm25"] or 0.0), 3),
            "vn_max_pm25_ugm3": round(float(hourly_stats["vn_max_pm25"] or 0.0), 3),
        },
        "episodes": {
            "episode_count": int(ep_stats["episode_count"] or 0),
            "cells_with_episodes": int(ep_stats["cells_with_episodes"] or 0),
            "max_duration_hours": int(ep_stats["max_duration_hours"] or 0),
            "mean_duration_hours": round(float(ep_stats["mean_duration_hours"] or 0.0), 2),
            "peak_episode_pm25_ugm3": round(float(ep_stats["peak_episode_pm25"] or 0.0), 3),
        },
        "timings_sec": {k: round(v, 3) for k, v in stage_timings_sec.items()},
    }


def write_quality_report(metrics: dict[str, Any], report_path: Path | str) -> None:
    """Ghi báo cáo JSON mã hóa UTF-8 vào tệp cục bộ hoặc đường dẫn s3a://."""
    if str(report_path).startswith("s3a://"):
        s3().pipe_file(str(report_path)[6:], json.dumps(metrics, ensure_ascii=False, indent=2).encode())
        return
    report_path = Path(report_path)
    report_path.parent.mkdir(parents=True, exist_ok=True)
    with open(report_path, "w", encoding="utf-8") as fh:
        json.dump(metrics, fh, ensure_ascii=False, indent=2)
