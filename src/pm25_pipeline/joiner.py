"""Ghép dữ liệu bụi và khí tượng trên cùng lưới thời gian."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pm25_pipeline.schemas import HOURLY_OUTPUT_COLUMNS


def build_hourly_table(
    spark: SparkSession,
    pm25_vn_df: DataFrame,
    weather_vn_df: DataFrame,
    vn_land_mask_df: DataFrame,
) -> DataFrame:
    """Tạo một dòng cho mỗi cặp ô lưới và giờ UTC trong kỳ xử lý.

    Khoảng giờ bao gồm mốc sớm nhất và muộn nhất của cả hai nguồn sau lọc.
    Phép ghép trái giữ lại cả những giờ thiếu dữ liệu để kiểm toán độ phủ.

    Raises:
        ValueError: Cả hai nguồn đều không có mốc giờ sau khi lọc.
    """
    bounds = (
        pm25_vn_df.select("hour_utc")
        .unionByName(weather_vn_df.select("hour_utc"))
        .agg(
            F.min("hour_utc").cast("long").alias("min_h"),
            F.max("hour_utc").cast("long").alias("max_h"),
        )
        .first()
    )
    if bounds.min_h is None:
        raise ValueError("Cannot build hourly spine: both PM2.5 and weather datasets are empty after masking.")

    # Dùng giây Unix để múi giờ của driver không làm lệch hai mốc UTC.
    hours_df = spark.range(bounds.min_h, bounds.max_h + 1, 3600).select(
        F.col("id").cast("timestamp").alias("hour_utc")
    )

    spine_df = hours_df.crossJoin(F.broadcast(vn_land_mask_df))

    pm_cols = pm25_vn_df.select("grid_id", "hour_utc", "pm25_ugm3", "valid_pm25_count")
    wx_cols = weather_vn_df.select(
        "grid_id",
        "hour_utc",
        "temp_c",
        "dewpoint_c",
        "rh_pct",
        "wind_speed_ms",
        "wind_dir_deg",
        "blh_m",
    )

    joined = (
        spine_df.join(pm_cols, on=["grid_id", "hour_utc"], how="left")
        .join(wx_cols, on=["grid_id", "hour_utc"], how="left")
        .withColumn("valid_pm25_count", F.coalesce(F.col("valid_pm25_count"), F.lit(0)))
        .withColumn("is_missing_pm25", F.col("pm25_ugm3").isNull())
        .withColumn(
            "is_missing_weather",
            F.col("temp_c").isNull() | F.col("wind_speed_ms").isNull() | F.col("blh_m").isNull(),
        )
        .withColumn(
            "hour_vn",
            F.date_format(
                F.from_utc_timestamp(F.col("hour_utc"), "Asia/Ho_Chi_Minh"),
                "yyyy-MM-dd'T'HH:mm:ss'+07:00'",
            ),
        )
        .withColumn("year", F.year(F.col("hour_utc")))
        .withColumn("month", F.month(F.col("hour_utc")))
    )

    return joined.select(*HOURLY_OUTPUT_COLUMNS)
