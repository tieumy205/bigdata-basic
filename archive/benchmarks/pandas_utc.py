"""Đo lại Pandas sau khi phân các bản ghi GEOS-CF về đúng tháng theo giờ UTC."""

from pathlib import Path
import json
import struct
import time
import sys
import argparse
from functools import partial

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from scripts.cluster import pandas_baseline as base
import numpy as np
import pandas as pd
import pyarrow as pa
from pm25_pipeline.config import PipelineConfig


def scan(cfg):
    incoming = {}
    for f in cfg.raw_geos_dir.glob('*/*.dods'):
        with f.open('rb') as stream:
            for line in stream:
                if line.strip() == b'Data:':
                    break
            size, _ = struct.unpack('>II',stream.read(8))
            stream.seek(size*4,1)
            size, _ = struct.unpack('>II',stream.read(8))
            days = np.frombuffer(stream.read(size*8), dtype='>f8')
        seconds = np.rint((days-719164)*86400).astype('int64')
        months = seconds.astype('datetime64[s]').astype('datetime64[M]')
        targets = set(months.astype(str)) - {f.parent.name}
        for target in targets:
            incoming.setdefault(target, []).append(f)
    return incoming


def decode(config, month, mask, *, incoming):
    (pm, n_pm), weather = base.decode(config, month, mask)
    begin=pd.Timestamp(month+'-01',tz='UTC')
    end=begin+pd.offsets.MonthBegin()
    def in_month(df):
        return df.loc[df.hour_utc.ge(begin) & df.hour_utc.lt(end)]
    parts=[in_month(pm)]
    for f in incoming.get(month,[]):
        batch=pa.record_batch({'file_path':[str(f)]})
        for data in base.read_geos_batches(iter([batch])):
            extra=in_month(data.to_pandas(use_threads=False))
            if len(extra):
                parts.append(extra.merge(mask[['lat','lon','grid_id']],on=['lat','lon']))
    yield pd.concat(parts,ignore_index=True),n_pm
    yield weather


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check-only", action="store_true", help="Check input paths and scan timestamps only")
    args = parser.parse_args()
    if Path.cwd() != ROOT:
        parser.error("Run from the repository root")
    cfg = PipelineConfig()
    keys = [(year, month) for year in range(2020, 2026) for month in range(1, 13)]
    for year, month in keys:
        name = f"{year}-{month:02d}"
        for directory, pattern in [(cfg.raw_geos_dir, "*.dods"), (cfg.raw_era5_dir, "*.h5")]:
            if not any((directory / name).glob(pattern)):
                parser.error(f"Missing inputs in {directory / name}")
    spark = json.loads((base.BASE / "metrics/run_report.json").read_text())
    if not cfg.vn_mask_path.is_file() or spark["episodes"]["episode_count"] != 78584:
        parser.error("Expected the mainland mask and the 72-month Spark reference")
    start = time.perf_counter()
    incoming = scan(cfg)
    if args.check_only:
        print(f"{len(keys)} months, {len(incoming)} months with incoming UTC records")
        return
    result = base.run(len(keys), periods=keys, decoder=partial(decode, incoming=incoming))
    result["wall_sec_including_timestamp_scan"] = time.perf_counter() - start
    base.compare_to_spark(result, periods=keys)
    result["episode_count_matches_spark"] = result.get("episodes") == spark["episodes"]["episode_count"]
    print(json.dumps(result, indent=2))
    if not result.get("matches_spark") or not result["episode_count_matches_spark"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
