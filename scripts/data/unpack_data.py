"""Giải nén bộ dữ liệu của dự án bằng thư viện chuẩn Python."""

import argparse
from pathlib import Path, PureWindowsPath
import re
import shutil
import stat
from tempfile import TemporaryDirectory
from zipfile import BadZipFile, ZipFile


ROOT = Path(__file__).resolve().parents[2]
DATA_DIRS = ("raw", "reference", "clean")
PORTABLE_NAME = re.compile(r"[a-zA-Z0-9_.=-]+")


def unpack(archive_path: Path, destination: Path) -> None:
    """Giải nén đầu vào, kết quả sạch hoặc bộ ZIP cũ chứa cả hai.

    Các tệp được giải nén vào thư mục tạm trước khi chuyển sang đích.

    Raises:
        FileExistsError: Đường dẫn đích của một thư mục trong ZIP đã tồn tại.
        ValueError: ZIP có mục không hợp lệ, trùng tên hoặc thiếu thư mục.
        BadZipFile: Tệp nén không đúng định dạng ZIP hoặc bị hỏng.
    """
    destination.mkdir(parents=True, exist_ok=True)

    def require_empty_targets() -> None:
        for name in roots:
            target = destination / name
            if target.exists() or target.is_symlink():
                raise FileExistsError(f"Dataset path already exists: {target}")

    with TemporaryDirectory(prefix=".unpack-", dir=destination) as temp:
        staging = Path(temp)
        seen: set[str] = set()
        with ZipFile(archive_path) as archive:
            roots = {entry.orig_filename.split("/", 1)[0] for entry in archive.infolist()}
            if roots not in ({"raw", "reference"}, {"clean"}, set(DATA_DIRS)):
                raise ValueError("Expected raw and reference, clean, or all three directories.")
            require_empty_targets()
            for entry in archive.infolist():
                parts = entry.orig_filename.split("/")
                file_type = stat.S_IFMT(entry.external_attr >> 16)
                if (
                    len(parts) < 2
                    or parts[0] not in DATA_DIRS
                    or file_type not in (0, stat.S_IFREG)
                    or any(
                        not PORTABLE_NAME.fullmatch(part)
                        or part.endswith(".")
                        or PureWindowsPath(part).is_reserved()
                        for part in parts
                    )
                ):
                    raise ValueError(f"Invalid dataset member: {entry.orig_filename!r}")

                key = entry.orig_filename.lower()
                if key in seen:
                    raise ValueError(f"Duplicate dataset member: {entry.orig_filename!r}")
                seen.add(key)
                target = staging.joinpath(*parts)
                target.parent.mkdir(parents=True, exist_ok=True)
                with archive.open(entry) as source, target.open("xb") as output:
                    shutil.copyfileobj(source, output, length=1024 * 1024)

        require_empty_targets()
        moved = []
        try:
            for name in roots:
                (staging / name).rename(destination / name)
                moved.append(name)
        except OSError:
            for name in reversed(moved):
                (destination / name).rename(staging / name)
            raise


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", nargs="?", type=Path, default=ROOT / "bigdata-basic-data.zip")
    parser.add_argument("--data-dir", type=Path, default=ROOT / "docs" / "data")
    args = parser.parse_args()
    try:
        unpack(args.archive, args.data_dir)
    except (BadZipFile, OSError, RuntimeError, ValueError) as error:
        parser.exit(1, f"Extraction failed: {error}\n")
    print(f"Extracted dataset to {args.data_dir.resolve()}")


if __name__ == "__main__":
    main()
