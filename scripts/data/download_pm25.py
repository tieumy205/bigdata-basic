#!/usr/bin/env python3
"""Tải dữ liệu PM2.5 của NASA GEOS-CF v1 qua OPeNDAP ở dạng DODS nhị phân."""

import argparse
import calendar
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
import struct
import time
import requests

OPENDAP_DODS_BASE = "https://opendap.nccs.nasa.gov/dods/gmao/geos-cf/assim/chm_tavg_1hr_g1440x721_v1.dods"
EPOCH_START_UTC = datetime(2018, 1, 1, 0, 30, tzinfo=timezone.utc)

# Lưới GEOS-CF trong khung tải có 61 vĩ độ từ 8,5 đến 23,5°B và 31 kinh độ từ 102 đến 109,5°Đ.
LAT_START_IDX, LAT_END_IDX = 394, 454
LON_START_IDX, LON_END_IDX = 1128, 1158
N_LAT = LAT_END_IDX - LAT_START_IDX + 1
N_LON = LON_END_IDX - LON_START_IDX + 1


def iter_months(start_ym: str, end_ym: str) -> list[tuple[int, int]]:
    sy, sm = [int(x) for x in start_ym.split("-")]
    ey, em = [int(x) for x in end_ym.split("-")]
    months = []
    y, m = sy, sm
    while (y, m) <= (ey, em):
        months.append((y, m))
        if m == 12:
            y += 1
            m = 1
        else:
            m += 1
    return months


def hour_index(dt_utc: datetime) -> int:
    delta = dt_utc - EPOCH_START_UTC
    return int(round(delta.total_seconds() / 3600.0))


def expected_dods_body_len(n_hours: int) -> int:
    n_pm = n_hours * 1 * N_LAT * N_LON
    return (
        8 + n_pm * 4
        + 8 + n_hours * 8
        + 8 + 1 * 8
        + 8 + N_LAT * 8
        + 8 + N_LON * 8
    )


def validate_dods_bytes(raw_bytes: bytes, n_hours: int) -> bool:
    sep = b"\nData:\n"
    if sep not in raw_bytes:
        return False
    _, body = raw_bytes.split(sep, 1)
    if len(body) != expected_dods_body_len(n_hours):
        return False
    c1, c2 = struct.unpack(">II", body[:8])
    return c1 == c2 == (n_hours * N_LAT * N_LON)


def month_halves(year: int, month: int) -> list[tuple[str, int, int, int]]:
    """Chia tháng thành hai phần để tránh vượt giới hạn bộ đệm của máy chủ.

    Returns:
        Danh sách các bộ gồm nhãn, chỉ số giờ đầu, chỉ số giờ cuối và số giờ.
        Phần đầu kết thúc vào ngày 15, phần sau bắt đầu từ ngày 16.
    """
    last_day = calendar.monthrange(year, month)[1]
    halves = [
        ("part1_d01_15", 1, 15),
        (f"part2_d16_{last_day:02d}", 16, last_day),
    ]
    out = []
    for label, d0, d1 in halves:
        t0 = datetime(year, month, d0, 0, 30, tzinfo=timezone.utc)
        t1 = datetime(year, month, d1, 23, 30, tzinfo=timezone.utc)
        n_hours = (d1 - d0 + 1) * 24
        out.append((label, hour_index(t0), hour_index(t1), n_hours))
    return out


def fetch_half(year: int, month: int, label: str, i_start: int, i_end: int, n_hours: int, out_dir: Path) -> str:
    ym_str = f"{year:04d}-{month:02d}"
    month_dir = out_dir / ym_str
    month_dir.mkdir(parents=True, exist_ok=True)
    out_file = month_dir / f"geos_cf_pm25_{year:04d}_{month:02d}_{label}.dods"

    if out_file.exists() and validate_dods_bytes(out_file.read_bytes(), n_hours):
        return f"[SKIP] {ym_str} {label} already valid ({out_file.stat().st_size / 1024 / 1024:.2f} MB)"

    url = (
        f"{OPENDAP_DODS_BASE}?pm25_rh35_gcc"
        f"%5B{i_start}:{i_end}%5D%5B0:0%5D"
        f"%5B{LAT_START_IDX}:{LAT_END_IDX}%5D%5B{LON_START_IDX}:{LON_END_IDX}%5D"
    )
    for attempt in range(5):
        t0 = time.time()
        try:
            resp = requests.get(url, timeout=90)
            if resp.status_code == 200 and validate_dods_bytes(resp.content, n_hours):
                tmp_file = out_file.with_suffix(".dods.tmp")
                tmp_file.write_bytes(resp.content)
                tmp_file.replace(out_file)
                return (
                    f"[OK] GEOS-CF {ym_str} {label}: "
                    f"{len(resp.content) / 1024 / 1024:.2f} MB ({n_hours}h) in {time.time() - t0:.1f}s"
                )
            last_err = f"HTTP {resp.status_code} (bytes={len(resp.content)})"
        except Exception as exc:
            last_err = str(exc)
        time.sleep(3 * (attempt + 1))

    raise RuntimeError(f"Failed GEOS-CF {ym_str} {label}: {last_err}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Download raw NASA GEOS-CF PM2.5 binary .dods (Tier-1 Vietnam bbox).")
    parser.add_argument("--start-month", default="2023-01", help="Start YYYY-MM (default: 2023-01)")
    parser.add_argument("--end-month", default="2025-12", help="End YYYY-MM (default: 2025-12)")
    parser.add_argument("--workers", type=int, default=4, help="Concurrent OPeNDAP requests")
    parser.add_argument("--out-dir", type=Path, default=Path("docs/data/raw/geos_cf"))
    args = parser.parse_args()

    tasks = []
    for y, m in iter_months(args.start_month, args.end_month):
        for label, i_s, i_e, nh in month_halves(y, m):
            tasks.append((y, m, label, i_s, i_e, nh))

    t_start = time.time()
    print(f"Downloading {len(tasks)} GEOS-CF half-month files ({args.start_month}..{args.end_month}) with {args.workers} workers...", flush=True)
    done = 0
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = [pool.submit(fetch_half, y, m, lbl, s, e, nh, args.out_dir) for y, m, lbl, s, e, nh in tasks]
        for fut in as_completed(futures):
            done += 1
            print(f"({done}/{len(tasks)}) {fut.result()}", flush=True)
    print(f"Completed all {len(tasks)} GEOS-CF files in {time.time() - t_start:.1f}s!", flush=True)


if __name__ == "__main__":
    main()
