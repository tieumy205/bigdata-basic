"""Khởi tạo hai bucket trên MinIO và tải lên dữ liệu đầu vào của kỳ đã chọn."""

import argparse
from pathlib import Path

from pm25_pipeline.storage import s3


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=Path("/input"))
    parser.add_argument("--months", type=int, choices=(36, 72), default=36)
    parser.add_argument("--init-only", action="store_true")
    args = parser.parse_args()
    fs = s3()
    for bucket in ("raw", "clean-cluster"):
        if not fs.exists(bucket):
            fs.mkdir(bucket)
    if args.init_only:
        return
    paths = [args.data / "reference/vn_grid_mask.csv"]
    for year in range(2026 - args.months // 12, 2026):
        for month in range(1, 13):
            for source, pattern, count in (("era5", "*.h5", 1), ("geos_cf", "*.dods", 2)):
                folder = args.data / "raw" / source / f"{year}-{month:02d}"
                files = sorted(folder.glob(pattern))
                if len(files) != count:
                    raise ValueError(f"Expected {count} {pattern} files in {folder}, found {len(files)}")
                paths.extend(files)
    for path in paths:
        key = "raw/" + path.relative_to(args.data).as_posix()
        fs.put_file(str(path), key)
        if fs.size(key) != path.stat().st_size:
            raise ValueError(f"Upload size mismatch for {key}")
    print(f"Uploaded {len(paths)} objects ({args.months} months including mask).")


if __name__ == "__main__":
    main()
