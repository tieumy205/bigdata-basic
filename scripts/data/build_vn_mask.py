#!/usr/bin/env python3
"""Tạo mặt nạ đất liền Việt Nam hoặc bổ sung ô đại diện cho các địa danh biển đảo."""

import argparse
from collections import Counter
import math
import re
import subprocess
import csv
import json
from pathlib import Path
import requests

GEOBOUNDARIES_ADM1_URL = (
    "https://www.geoboundaries.org/data/snapshots/"
    "1c423398df24ddf6e730b116567d2181c9782778d0459c3f3b76ca2f9f12b6bc/"
    "gbOpen/VNM/ADM1/geoBoundaries-VNM-ADM1_simplified.geojson"
)

REGION_BY_PROVINCE = {
    # Đồng bằng sông Hồng
    "Hà Nội": "Đồng bằng sông Hồng",
    "Vĩnh Phúc": "Đồng bằng sông Hồng",
    "Bắc Ninh": "Đồng bằng sông Hồng",
    "Quảng Ninh": "Đồng bằng sông Hồng",
    "Hải Dương": "Đồng bằng sông Hồng",
    "Hải Phòng": "Đồng bằng sông Hồng",
    "Hưng Yên": "Đồng bằng sông Hồng",
    "Thái Bình": "Đồng bằng sông Hồng",
    "Hà Nam": "Đồng bằng sông Hồng",
    "Nam Định": "Đồng bằng sông Hồng",
    "Ninh Bình": "Đồng bằng sông Hồng",
    # Trung du và miền núi phía Bắc
    "Hà Giang": "Trung du và miền núi phía Bắc",
    "Cao Bằng": "Trung du và miền núi phía Bắc",
    "Bắc Kạn": "Trung du và miền núi phía Bắc",
    "Tuyên Quang": "Trung du và miền núi phía Bắc",
    "Lào Cai": "Trung du và miền núi phía Bắc",
    "Yên Bái": "Trung du và miền núi phía Bắc",
    "Thái Nguyên": "Trung du và miền núi phía Bắc",
    "Lạng Sơn": "Trung du và miền núi phía Bắc",
    "Bắc Giang": "Trung du và miền núi phía Bắc",
    "Phú Thọ": "Trung du và miền núi phía Bắc",
    "Điện Biên": "Trung du và miền núi phía Bắc",
    "Lai Châu": "Trung du và miền núi phía Bắc",
    "Sơn La": "Trung du và miền núi phía Bắc",
    "Hòa Bình": "Trung du và miền núi phía Bắc",
    # Bắc Trung Bộ và Duyên hải miền Trung
    "Thanh Hóa": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Nghệ An": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Hà Tĩnh": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Quảng Bình": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Quảng Trị": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Thừa Thiên Huế": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Thừa Thiên - Huế": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Đà Nẵng": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Quảng Nam": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Quảng Ngãi": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Bình Định": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Phú Yên": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Khánh Hòa": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Ninh Thuận": "Bắc Trung Bộ và Duyên hải miền Trung",
    "Bình Thuận": "Bắc Trung Bộ và Duyên hải miền Trung",
    # Tây Nguyên
    "Kon Tum": "Tây Nguyên",
    "Gia Lai": "Tây Nguyên",
    "Đắk Lắk": "Tây Nguyên",
    "Đăk Lăk": "Tây Nguyên",
    "Đắk Nông": "Tây Nguyên",
    "Lâm Đồng": "Tây Nguyên",
    # Đông Nam Bộ
    "Bình Phước": "Đông Nam Bộ",
    "Tây Ninh": "Đông Nam Bộ",
    "Bình Dương": "Đông Nam Bộ",
    "Đồng Nai": "Đông Nam Bộ",
    "Bà Rịa - Vũng Tàu": "Đông Nam Bộ",
    "Bà Rịa-Vũng Tàu": "Đông Nam Bộ",
    "Bà Rịa–Vũng Tàu": "Đông Nam Bộ",
    "Ho Chi Minh": "Đông Nam Bộ",
    "Hồ Chí Minh": "Đông Nam Bộ",
    "TP. Hồ Chí Minh": "Đông Nam Bộ",
    "Thành phố Hồ Chí Minh": "Đông Nam Bộ",
    # Đồng bằng sông Cửu Long
    "Long An": "Đồng bằng sông Cửu Long",
    "Tiền Giang": "Đồng bằng sông Cửu Long",
    "Bến Tre": "Đồng bằng sông Cửu Long",
    "Trà Vinh": "Đồng bằng sông Cửu Long",
    "Vĩnh Long": "Đồng bằng sông Cửu Long",
    "Đồng Tháp": "Đồng bằng sông Cửu Long",
    "An Giang": "Đồng bằng sông Cửu Long",
    "Kiên Giang": "Đồng bằng sông Cửu Long",
    "Cần Thơ": "Đồng bằng sông Cửu Long",
    "Hậu Giang": "Đồng bằng sông Cửu Long",
    "Sóc Trăng": "Đồng bằng sông Cửu Long",
    "Bạc Liêu": "Đồng bằng sông Cửu Long",
    "Cà Mau": "Đồng bằng sông Cửu Long",
}


def point_in_ring(lon: float, lat: float, ring: list) -> bool:
    inside = False
    n = len(ring)
    j = n - 1
    for i in range(n):
        xi, yi = ring[i][0], ring[i][1]
        xj, yj = ring[j][0], ring[j][1]
        if ((yi > lat) != (yj > lat)) and (
            lon < (xj - xi) * (lat - yi) / (yj - yi + 1e-15) + xi
        ):
            inside = not inside
        j = i
    return inside


def point_in_geom(lon: float, lat: float, geom: dict) -> bool:
    polys = [geom["coordinates"]] if geom["type"] == "Polygon" else geom["coordinates"]
    for poly in polys:
        if point_in_ring(lon, lat, poly[0]):
            if not any(point_in_ring(lon, lat, hole) for hole in poly[1:]):
                return True
    return False


def ensure_geojson(geojson_path: Path) -> dict:
    geojson_path.parent.mkdir(parents=True, exist_ok=True)
    if not geojson_path.exists():
        resp = requests.get(GEOBOUNDARIES_ADM1_URL, timeout=30)
        resp.raise_for_status()
        geojson_path.write_bytes(resp.content)
    return json.loads(geojson_path.read_text(encoding="utf-8"))


def build_mask(geojson_path: Path, out_csv_path: Path) -> None:
    """Xác định tỉnh và vùng theo tâm mỗi ô lưới rồi ghi mặt nạ dạng CSV."""
    gj = ensure_geojson(geojson_path)
    provs = []
    for feat in gj["features"]:
        raw_name = feat["properties"].get("shapeName", "").strip()
        geom = feat["geometry"]
        polys = [geom["coordinates"]] if geom["type"] == "Polygon" else geom["coordinates"]
        xs = [pt[0] for poly in polys for pt in poly[0]]
        ys = [pt[1] for poly in polys for pt in poly[0]]
        provs.append((raw_name, (min(xs), min(ys), max(xs), max(ys)), geom))

    lats = [round(8.5 + 0.25 * i, 2) for i in range(61)]
    lons = [round(102.0 + 0.25 * j, 2) for j in range(31)]

    out_csv_path.parent.mkdir(parents=True, exist_ok=True)
    in_vn_count = 0
    with open(out_csv_path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["grid_id", "lat", "lon", "in_vietnam", "province_name", "region_name"])
        for lat in lats:
            for lon in lons:
                grid_id = f"VN025_{lat:05.2f}N_{lon:06.2f}E".replace(".", "p")
                matched_prov = ""
                for pname, (x0, y0, x1, y1), geom in provs:
                    if x0 <= lon <= x1 and y0 <= lat <= y1:
                        if point_in_geom(lon, lat, geom):
                            matched_prov = pname
                            break
                in_vn = bool(matched_prov)
                if in_vn:
                    in_vn_count += 1
                region = REGION_BY_PROVINCE.get(matched_prov, "Khác" if in_vn else "")
                writer.writerow([grid_id, f"{lat:.2f}", f"{lon:.2f}", str(in_vn).lower(), matched_prov, region])

    print(
        f"Saved mask to {out_csv_path}: {in_vn_count}/{len(lats)*len(lons)} grid cells inside Vietnam land boundary."
    )


DMS = re.compile(r"""(\d{1,3})\s*°\s*(\d{1,2})\s*['′]\s*(\d{1,2})\s*(?:''|″|")""")
FIELDS = ["grid_id", "lat", "lon", "in_vietnam", "province_name", "region_name"]


def read_locations(pdf):
    extracted = subprocess.run(
        ["pdftotext", "-layout", str(pdf), "-"], capture_output=True, text=True, check=True
    ).stdout
    points = []
    for line in extracted.splitlines():
        if line.count("°") < 2:
            continue
        pairs = DMS.findall(line)
        if len(pairs) != 2:
            raise ValueError(f"Cannot parse gazetteer coordinates: {line.strip()}")
        points.append(tuple(int(d) + int(m) / 60 + int(s) / 3600 for d, m, s in pairs))
    if not points or any(not (0 <= lat <= 30 and 100 <= lon <= 120) for lat, lon in points):
        raise ValueError("No usable Vietnam marine gazetteer coordinates")
    transformed = subprocess.run(
        ["cs2cs", "-f", "%.9f", "EPSG:4756", "EPSG:4326"],
        input="".join(f"{lat:.10f} {lon:.10f}\n" for lat, lon in points),
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    positions = [tuple(float(value) for value in row.split()[:2]) for row in transformed.splitlines()]
    if len(positions) != len(points):
        raise ValueError("Incomplete coordinate conversion")
    return positions


def nearest_grid_cell(lat, lon):
    return math.floor(lat * 4 + .5) / 4, math.floor(lon * 4 + .5) / 4


def extend_mask(args):
    """Bổ sung các ô gần tọa độ địa danh nhất vào mặt nạ trên lưới mở rộng."""
    import h5py

    with h5py.File(args.era5, "r") as dataset:
        grid = sorted((float(lat), float(lon)) for lat in dataset["latitude"][:] for lon in dataset["longitude"][:])
    with args.base_mask.open(newline="", encoding="utf-8") as source:
        land = {(float(row["lat"]), float(row["lon"])): row
                for row in csv.DictReader(source) if row["in_vietnam"].lower() == "true"}
    locations = read_locations(args.gazetteer)
    targets = Counter(nearest_grid_cell(lat, lon) for lat, lon in locations)
    if (set(land) | set(targets)) - set(grid):
        raise ValueError("The ERA5 grid does not cover all selected cells")
    if args.out.resolve() == args.base_mask.resolve():
        raise ValueError("Use a separate output for the experimental mask")

    args.out.parent.mkdir(parents=True, exist_ok=True)
    with args.out.open("w", newline="", encoding="utf-8") as destination:
        writer = csv.DictWriter(destination, fieldnames=FIELDS)
        writer.writeheader()
        for lat, lon in grid:
            cell = (lat, lon)
            is_sample = cell in targets
            writer.writerow(land.get(cell, {
                "grid_id": f"VN025_{lat:05.2f}N_{lon:06.2f}E".replace(".", "p"),
                "lat": f"{lat:.2f}",
                "lon": f"{lon:.2f}",
                "in_vietnam": str(is_sample).lower(),
                "province_name": "",
                "region_name": "Ô địa danh biển đảo bổ sung" if is_sample else "",
            }))
    meta = {
        "grid_cells": len(grid),
        "base_mask_cells": len(land),
        "gazetteer_locations": len(locations),
        "gazetteer_cells": len(targets),
        "overlap_cells": len(targets.keys() & land.keys()),
        "added_cells": len(targets.keys() - land.keys()),
        "selected_cells": len(targets.keys() | land.keys()),
        "selection": "Existing ADM1 mask plus nearest 0.25-degree cells to gazetteer points",
        "source": "https://mae.gov.vn/noidung/Lists/VBQPPL/Attachments/514/1_DanhMuc_TT_DiaDanh_BanHanh.pdf",
        "datum_conversion": "EPSG:4756 to EPSG:4326 via PROJ, approximate for offshore locations",
    }
    args.out.with_suffix(".json").write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(meta, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    reference = Path("docs/data/reference")
    parser.add_argument("--geojson", type=Path, default=reference / "vn_adm1.geojson")
    parser.add_argument("--out", type=Path)
    parser.add_argument("--gazetteer", type=Path, help="PDF annex to Circular 33/2024/TT-BTNMT")
    parser.add_argument("--era5", type=Path, help="Expanded ERA5 HDF5 grid")
    parser.add_argument("--base-mask", type=Path, help="Existing land mask to extend")
    args = parser.parse_args()
    if args.gazetteer or args.era5 or args.base_mask:
        if not (args.gazetteer and args.era5 and args.out):
            parser.error("Marine sampling needs --gazetteer, --era5 and a separate --out")
        args.base_mask = args.base_mask or reference / "vn_grid_mask.csv"
        extend_mask(args)
    else:
        build_mask(args.geojson, args.out or reference / "vn_grid_mask.csv")


if __name__ == "__main__":
    main()
