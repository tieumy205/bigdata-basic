"""Khai báo lược đồ Spark của dữ liệu thô và thứ tự cột của các bảng đầu ra."""

from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

RAW_PM25_SCHEMA = StructType(
    [
        StructField("raw_time_utc", TimestampType(), nullable=False),
        StructField("hour_utc", TimestampType(), nullable=False),
        StructField("lat", DoubleType(), nullable=False),
        StructField("lon", DoubleType(), nullable=False),
        StructField("pm25_raw_ugm3", DoubleType(), nullable=True),
        StructField("source_file", StringType(), nullable=False),
    ]
)

RAW_WEATHER_SCHEMA = StructType(
    [
        StructField("hour_utc", TimestampType(), nullable=False),
        StructField("lat", DoubleType(), nullable=False),
        StructField("lon", DoubleType(), nullable=False),
        StructField("t2m_k", DoubleType(), nullable=True),
        StructField("d2m_k", DoubleType(), nullable=True),
        StructField("u10_ms", DoubleType(), nullable=True),
        StructField("v10_ms", DoubleType(), nullable=True),
        StructField("blh_m", DoubleType(), nullable=True),
    ]
)

VN_MASK_SCHEMA = StructType(
    [
        StructField("grid_id", StringType(), nullable=False),
        StructField("lat", DoubleType(), nullable=False),
        StructField("lon", DoubleType(), nullable=False),
        StructField("in_vietnam", BooleanType(), nullable=False),
        StructField("province_name", StringType(), nullable=True),
        StructField("region_name", StringType(), nullable=True),
    ]
)

HOURLY_OUTPUT_COLUMNS = [
    "grid_id",
    "lat",
    "lon",
    "province_name",
    "region_name",
    "hour_utc",
    "hour_vn",
    "year",
    "month",
    "pm25_ugm3",
    "valid_pm25_count",
    "temp_c",
    "dewpoint_c",
    "rh_pct",
    "wind_speed_ms",
    "wind_dir_deg",
    "blh_m",
    "is_missing_pm25",
    "is_missing_weather",
]

EPISODE_OUTPUT_COLUMNS = [
    "episode_id",
    "grid_id",
    "lat",
    "lon",
    "province_name",
    "region_name",
    "start_hour_utc",
    "end_hour_utc",
    "start_hour_vn",
    "end_hour_vn",
    "duration_hours",
    "max_pm25_ugm3",
    "mean_pm25_ugm3",
    "mean_temp_c",
    "mean_wind_speed_ms",
    "mean_rh_pct",
    "mean_blh_m",
    "touch_missing_boundary",
]
