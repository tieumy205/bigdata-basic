#!/usr/bin/env python3
"""Tải dữ liệu khí tượng ERA5 từ kho NSF NCAR trên Amazon S3.

Mỗi tiến trình tải dữ liệu theo tháng để tránh dùng chung khóa của h5py.
Các yêu cầu HTTP Range đọc song song những khối HDF5 giao với khung tải.
"""

import argparse
import asyncio
import calendar
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path
import time
import zlib

import aiohttp
import fsspec
import h5py
import numpy as np

S3_BASE = "https://nsf-ncar-era5.s3.amazonaws.com/e5.oper.an.sfc"

# Trên lưới ERA5, chỉ số hàng tăng từ Bắc xuống Nam. Chỉ số cuối mỗi lát cắt bị loại.
I_START, I_END = 266, 327  # 61 vĩ độ từ 23,5 đến 8,5°B.
J_START, J_END = 408, 439  # 31 kinh độ từ 102 đến 109,5°Đ.

ERA5_VARS = [
    ("128_167_2t", "VAR_2T"),
    ("128_168_2d", "VAR_2D"),
    ("128_165_10u", "VAR_10U"),
    ("128_166_10v", "VAR_10V"),
    ("128_159_blh", "BLH"),
]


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


def h5_is_valid(fp: Path, expected_hours: int) -> bool:
    if not fp.exists() or fp.stat().st_size < 1_000_000:
        return False
    try:
        with h5py.File(fp, "r") as hf:
            for _, vname in ERA5_VARS:
                if vname not in hf or hf[vname].shape != (expected_hours, 61, 31):
                    return False
            return "utc_date" in hf and len(hf["utc_date"]) == expected_hours
    except Exception:
        return False


async def _fetch_chunks_async(
    url: str,
    shape: tuple[int, int, int],
    cshape: tuple[int, int, int],
    dt_str: str,
    vn_chunks: list[tuple[int, int, int, int, int, int]],
) -> np.ndarray:
    out = np.empty((shape[0], I_END - I_START, J_END - J_START), dtype=np.float32)
    dt = np.dtype(dt_str)
    itemsize = dt.itemsize
    sem = asyncio.Semaphore(16)
    timeout = aiohttp.ClientTimeout(total=120)
    conn = aiohttp.TCPConnector(limit=16)

    async with aiohttp.ClientSession(connector=conn, timeout=timeout) as sess:
        async def _one(tc: int, ic: int, jc: int, off: int, sz: int, fmask: int) -> None:
            for attempt in range(4):
                try:
                    async with sem:
                        headers = {"Range": f"bytes={off}-{off + sz - 1}"}
                        async with sess.get(url, headers=headers) as resp:
                            resp.raise_for_status()
                            buf = await resp.read()
                    break
                except Exception:
                    if attempt == 3:
                        raise
                    await asyncio.sleep(1.5 * (attempt + 1))

            # Đảo thứ tự bộ lọc HDF5 khi đọc: giải nén trước, rồi khôi phục thứ tự byte.
            if not (fmask & 2):
                buf = zlib.decompress(buf)
            if not (fmask & 1):
                buf = np.frombuffer(buf, dtype=np.uint8).reshape(itemsize, -1).T.tobytes()

            carr = np.frombuffer(buf, dtype=dt).reshape(cshape)
            t_end = min(tc + cshape[0], shape[0])
            i_s, i_e = max(I_START, ic), min(I_END, ic + cshape[1])
            j_s, j_e = max(J_START, jc), min(J_END, jc + cshape[2])
            out[tc:t_end, i_s - I_START : i_e - I_START, j_s - J_START : j_e - J_START] = carr[
                : t_end - tc, i_s - ic : i_e - ic, j_s - jc : j_e - jc
            ]

        await asyncio.gather(*(_one(*c) for c in vn_chunks))
    return out


def fetch_single_var_fast(year: int, month: int, code: str, var_name: str) -> tuple[str, np.ndarray, dict]:
    ym = f"{year:04d}{month:02d}"
    last_day = calendar.monthrange(year, month)[1]
    fname = f"e5.oper.an.sfc.{code}.ll025sc.{ym}0100_{ym}{last_day:02d}23.nc"
    url = f"{S3_BASE}/{ym}/{fname}"

    for attempt in range(4):
        try:
            fs = fsspec.filesystem("https")
            coords = {}
            vn_chunks = []
            with fs.open(url, "rb", block_size=512 * 1024) as fh:
                with h5py.File(fh, "r") as hf:
                    ds = hf[var_name]
                    shape = ds.shape
                    cshape = ds.chunks
                    dt_str = ds.dtype.str
                    for idx in range(ds.id.get_num_chunks()):
                        info = ds.id.get_chunk_info(idx)
                        tc, ic, jc = info.chunk_offset
                        if (ic < I_END and ic + cshape[1] > I_START) and (jc < J_END and jc + cshape[2] > J_START):
                            vn_chunks.append((tc, ic, jc, info.byte_offset, info.size, info.filter_mask))
                    if var_name == "VAR_2T":
                        coords["latitude"] = hf["latitude"][I_START:I_END].astype(np.float64)
                        coords["longitude"] = hf["longitude"][J_START:J_END].astype(np.float64)
                        coords["time"] = hf["time"][:].astype(np.int32)
                        coords["utc_date"] = hf["utc_date"][:].astype(np.int64)

            arr = asyncio.run(_fetch_chunks_async(url, shape, cshape, dt_str, vn_chunks))
            return var_name, arr, coords
        except Exception as exc:
            last_err = str(exc)
            time.sleep(2 * (attempt + 1))

    raise RuntimeError(f"Failed ERA5 {ym} {var_name}: {last_err}")


def download_month_worker(args_tuple: tuple[int, int, str]) -> str:
    year, month, out_dir_str = args_tuple
    out_dir = Path(out_dir_str)
    ym_str = f"{year:04d}-{month:02d}"
    last_day = calendar.monthrange(year, month)[1]
    expected_hours = last_day * 24

    month_dir = out_dir / ym_str
    month_dir.mkdir(parents=True, exist_ok=True)
    out_file = month_dir / f"era5_sfc_{year:04d}_{month:02d}.h5"

    if h5_is_valid(out_file, expected_hours):
        return f"[SKIP] ERA5 {ym_str} already valid ({out_file.stat().st_size / 1024 / 1024:.2f} MB)"

    t0 = time.time()
    arrays: dict[str, np.ndarray] = {}
    coords: dict[str, np.ndarray] = {}

    for code, vname in ERA5_VARS:
        _, arr, cdict = fetch_single_var_fast(year, month, code, vname)
        arrays[vname] = arr
        coords.update(cdict)

    tmp_file = out_file.with_suffix(".h5.tmp")
    with h5py.File(tmp_file, "w") as out_hf:
        for k, v in coords.items():
            out_hf.create_dataset(k, data=v)
        for _, vname in ERA5_VARS:
            out_hf.create_dataset(vname, data=arrays[vname], compression="gzip", compression_opts=4)
    tmp_file.replace(out_file)

    mb = out_file.stat().st_size / 1024 / 1024
    return f"[OK] ERA5 {ym_str}: {mb:.2f} MB ({expected_hours}h x 5 vars) in {time.time() - t0:.1f}s"


def main() -> None:
    parser = argparse.ArgumentParser(description="Download raw NSF-NCAR ERA5 HDF5 slices (Tier-1 Vietnam bbox).")
    parser.add_argument("--start-month", default="2023-01", help="Start YYYY-MM (default: 2023-01)")
    parser.add_argument("--end-month", default="2025-12", help="End YYYY-MM (default: 2025-12)")
    parser.add_argument("--workers", type=int, default=6, help="Concurrent worker processes")
    parser.add_argument("--out-dir", type=Path, default=Path("docs/data/raw/era5"))
    args = parser.parse_args()

    months = [(y, m, str(args.out_dir)) for y, m in iter_months(args.start_month, args.end_month)]
    t_start = time.time()
    print(f"Downloading {len(months)} ERA5 months ({args.start_month}..{args.end_month}) across {args.workers} processes...", flush=True)
    done = 0
    with ProcessPoolExecutor(max_workers=args.workers) as pool:
        futures = [pool.submit(download_month_worker, task) for task in months]
        for fut in as_completed(futures):
            done += 1
            print(f"({done}/{len(months)}) {fut.result()}", flush=True)
    print(f"Completed all {len(months)} ERA5 months in {time.time() - t_start:.1f}s!", flush=True)


if __name__ == "__main__":
    main()
