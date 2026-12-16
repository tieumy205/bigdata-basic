"""Quản lý đường dẫn cục bộ và kết nối với kho dữ liệu tương thích S3."""

import os
from functools import lru_cache
from pathlib import Path

from fsspec.implementations.arrow import ArrowFSWrapper
from pyarrow.fs import S3FileSystem


def child(root: Path | str, *parts: str) -> Path | str:
    """Ghép các thành phần đường dẫn và giữ nguyên kiểu Path hoặc chuỗi của thư mục gốc."""
    if isinstance(root, Path):
        return root.joinpath(*parts)
    return "/".join([root.rstrip("/"), *parts])


@lru_cache(maxsize=1)
def s3():
    """Tạo và dùng lại kết nối MinIO trong cùng tiến trình từ các biến môi trường."""
    fs = S3FileSystem(endpoint_override=os.environ["MINIO_ENDPOINT"], scheme="http",
                      access_key=os.environ["AWS_ACCESS_KEY_ID"],
                      secret_key=os.environ["AWS_SECRET_ACCESS_KEY"],
                      region="us-east-1", allow_bucket_creation=True)
    return ArrowFSWrapper(fs)
