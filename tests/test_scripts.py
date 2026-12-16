"""Kiểm thử hồi quy cho các công cụ hỗ trợ sau khi tổ chức lại thư mục."""

import json
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from scripts.cluster import benchmark, experiments
from scripts.cluster.event_log import aggregate_events
from scripts.data import unpack_data
from scripts.report.audit import load_grid, sensitivity, spatial_events


def test_script_locations():
    root = Path(__file__).resolve().parents[1]
    assert unpack_data.ROOT == benchmark.ROOT == experiments.ROOT == root
    assert (benchmark.DEPLOY / "docker-compose.yml").is_file()
    assert experiments.periods(36)[0] == "2023-01"


def test_event_log(tmp_path):
    event = {
        "Event": "SparkListenerTaskEnd", "Task End Reason": {"Reason": "Success"},
        "Task Info": {"Executor ID": "1"},
        "Task Metrics": {"Shuffle Read Metrics": {"Remote Bytes Read": 30, "Local Bytes Read": 5},
                         "Memory Bytes Spilled": 10, "Disk Bytes Spilled": 8},
    }
    (tmp_path / "events_1").write_text(json.dumps(event) + '\n{"truncated":')
    totals = aggregate_events(tmp_path)
    assert totals["tasks"] == {"1": 1}
    assert totals["remote_read_bytes"] == 30
    assert totals["shuffle_read_bytes"] == 35


def test_audit_cross_year_nulls_and_duplicates(tmp_path):
    mask = tmp_path / "mask.csv"
    mask.write_text("grid_id,region_name,in_vietnam\nx,north,true\n")
    stats = dict(start_hour_utc="2020-12-31T23:00:00Z", end_hour_utc="2021-01-01T02:00:00Z",
                 vn_grid_cells=1, spine_rows=4, valid_pm25_rows=3)
    times = np.arange("2020-12-31T23", "2021-01-01T03", dtype="datetime64[h]").astype("datetime64[us]")
    columns = dict(grid_id=["x"]*4, hour_utc=times, pm25_ugm3=[100., 102., None, 105.],
                   temp_c=[20.]*4, wind_speed_ms=[1.]*4, rh_pct=[80.]*4, blh_m=[500.]*4)
    path = tmp_path / "hours.parquet"
    pq.write_table(pa.table(columns).take([3, 1, 2, 0]), path)
    _, _, data = load_grid(path, mask, stats)
    assert sensitivity(data["pm25_ugm3"], ["north"], [100], [1, 2, 3]) == {
        "100/1": {"north": 2}, "100/2": {"north": 1}, "100/3": {"north": 0}}
    pq.write_table(pa.table(columns).take([0, 0, 1, 2]), path)
    with pytest.raises(ValueError, match="Duplicate"):
        load_grid(path, mask, stats)
    assert spatial_events([], {})["connected_events"] == 0


def test_unpack_release_archives(tmp_path):
    """Cho phép giải nén riêng hai phần và giữ nguyên dữ liệu đã có."""
    from zipfile import ZipFile

    def package(filename, *roots):
        path = tmp_path / filename
        with ZipFile(path, "w") as archive:
            for root in roots:
                archive.writestr(f"{root}/example", root)
        return path

    inputs = package("inputs.zip", "raw", "reference")
    outputs = package("outputs.zip", "clean")
    legacy = package("legacy.zip", "raw", "reference", "clean")
    dest = tmp_path / "split"
    unpack_data.unpack(inputs, dest)
    unpack_data.unpack(outputs, dest)
    unpack_data.unpack(legacy, tmp_path / "legacy")
    for name in unpack_data.DATA_DIRS:
        assert (dest / name / "example").read_bytes() == (tmp_path / "legacy" / name / "example").read_bytes()
    with pytest.raises(FileExistsError):
        unpack_data.unpack(legacy, dest)
    with pytest.raises(ValueError):
        unpack_data.unpack(package("incomplete.zip", "raw"), tmp_path / "invalid")
    with pytest.raises(ValueError):
        unpack_data.unpack(package("unsafe.zip", "clean/.."), tmp_path / "unsafe")
