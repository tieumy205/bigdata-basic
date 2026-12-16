"""Nhận diện các đợt PM2.5 cao theo từng ô lưới."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from pm25_pipeline.schemas import EPISODE_OUTPUT_COLUMNS


def detect_high_pm25_episodes(
    hourly_df: DataFrame,
    threshold_ugm3: float = 100.0,
    min_hours: int = 12,
) -> DataFrame:
    """Gom các giờ liên tiếp có PM2.5 đạt hoặc vượt ngưỡng thành từng đợt.

    Args:
        hourly_df: Bảng có đúng một dòng cho mỗi ô và mỗi giờ, kể cả giờ thiếu.
        threshold_ugm3: Ngưỡng nồng độ PM2.5 theo µg/m³.
        min_hours: Số giờ liên tiếp tối thiểu của một đợt.

    Returns:
        Bảng có một dòng cho mỗi đợt đủ dài. Giờ thiếu PM2.5 ngắt chuỗi
        và được ghi nhận qua cờ touch_missing_boundary nếu nằm sát đợt.
    """
    w_ord = Window.partitionBy("grid_id").orderBy("hour_utc")
    w_cum = w_ord.rowsBetween(Window.unboundedPreceding, Window.currentRow)

    flagged = (
        hourly_df.withColumn(
            "is_high",
            (~F.col("is_missing_pm25")) & (F.col("pm25_ugm3") >= F.lit(float(threshold_ugm3))),
        )
        .withColumn("prev_is_high", F.lag("is_high", 1, False).over(w_ord))
        .withColumn("next_is_high", F.lead("is_high", 1, False).over(w_ord))
        .withColumn("prev_is_missing", F.lag("is_missing_pm25", 1, False).over(w_ord))
        .withColumn("next_is_missing", F.lead("is_missing_pm25", 1, False).over(w_ord))
        .withColumn(
            "is_new_run",
            F.when(F.col("is_high") & (~F.col("prev_is_high")), F.lit(1)).otherwise(F.lit(0)),
        )
        .withColumn("run_id", F.sum("is_new_run").over(w_cum))
        .withColumn(
            "row_touches_missing",
            ((~F.col("prev_is_high")) & F.col("prev_is_missing"))
            | ((~F.col("next_is_high")) & F.col("next_is_missing")),
        )
    )

    episodes = (
        flagged.filter(F.col("is_high"))
        .groupBy("grid_id", "lat", "lon", "province_name", "region_name", "run_id")
        .agg(
            F.min("hour_utc").alias("start_hour_utc"),
            F.max("hour_utc").alias("end_hour_utc"),
            F.count("*").cast("int").alias("duration_hours"),
            F.round(F.max("pm25_ugm3"), 3).alias("max_pm25_ugm3"),
            F.round(F.avg("pm25_ugm3"), 3).alias("mean_pm25_ugm3"),
            F.round(F.avg("temp_c"), 3).alias("mean_temp_c"),
            F.round(F.avg("wind_speed_ms"), 3).alias("mean_wind_speed_ms"),
            F.round(F.avg("rh_pct"), 3).alias("mean_rh_pct"),
            F.round(F.avg("blh_m"), 1).alias("mean_blh_m"),
            F.max("row_touches_missing").alias("touch_missing_boundary"),
        )
        .filter(F.col("duration_hours") >= F.lit(int(min_hours)))
        .withColumn(
            "start_hour_vn",
            F.date_format(
                F.from_utc_timestamp(F.col("start_hour_utc"), "Asia/Ho_Chi_Minh"),
                "yyyy-MM-dd'T'HH:mm:ss'+07:00'",
            ),
        )
        .withColumn(
            "end_hour_vn",
            F.date_format(
                F.from_utc_timestamp(F.col("end_hour_utc"), "Asia/Ho_Chi_Minh"),
                "yyyy-MM-dd'T'HH:mm:ss'+07:00'",
            ),
        )
        .withColumn(
            "episode_id",
            F.concat_ws(
                "_",
                F.col("grid_id"),
                F.date_format(F.col("start_hour_utc"), "yyyyMMdd'T'HH'Z'"),
            ),
        )
    )

    return episodes.select(*EPISODE_OUTPUT_COLUMNS).orderBy(
        F.desc("duration_hours"), F.desc("max_pm25_ugm3"), F.asc("grid_id")
    )
