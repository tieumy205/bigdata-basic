"""Vẽ bản đồ lưới 0,25° cho báo cáo từ mặt nạ và các bảng Parquet đã xử lý."""

import argparse
import csv
from collections import Counter
from html import escape
import json
from math import cos, radians
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

import pyarrow.compute as pc
import pyarrow.parquet as pq

DATA = Path("docs/data")
ASSETS = Path("docs/report/assets")
COLORS = ("#cde4ee", "#91c6d9", "#68aabf", "#2f718e", "#173653")
SCALE = 9.8
DX = SCALE * cos(radians(16))


def point(lon, lat, left):
    return left + (lon - 101.85) * DX, 30 + (23.65 - lat) * SCALE


def text(x, y, label, size=9, bold=False):
    weight = ' font-weight="bold"' if bold else ""
    return f'<text x="{x}" y="{y}" font-size="{size}"{weight}>{escape(label)}</text>'


def outline(features, project):
    for feature in features:
        geo = feature["geometry"]
        polygons = geo["coordinates"] if geo["type"] == "MultiPolygon" else [geo["coordinates"]]
        for polygon in polygons:
            for ring in polygon:
                coords = [project(lon, lat) for lon, lat in ring]
                path = " ".join(f"{x:.2f},{y:.2f}" for x, y in coords)
                yield f'<polygon points="{path}" fill="none" stroke="#43586c" stroke-width=".24"/>'


def panel(left, title, subtitle, rows, features, fill):
    parts = [text(left, 13, title, 12, True), text(left, 25, subtitle, 8)]
    border_x, border_y = point(101.875, 23.625, left)
    parts.append(f'<rect x="{border_x}" y="{border_y}" width="{31*.25*DX}" height="{61*.25*SCALE}" fill="#fbfdff" stroke="#8696a6" stroke-width=".5"/>')
    for row in rows:
        color = fill(row)
        if color is None:
            continue
        x, y = point(float(row["lon"]) - .125, float(row["lat"]) + .125, left)
        parts.append(f'<rect x="{x:.3f}" y="{y:.3f}" width="{DX*.25:.3f}" height="{SCALE*.25:.3f}" fill="{color}" shape-rendering="crispEdges"/>')
    # Chỉ vẽ cạnh chung một lần để đường biên giữa hai ô không bị đậm hơn khi in.
    for i in range(32):
        x = border_x + i * .25 * DX
        parts.append(f'<path d="M{x} {border_y}v{61*.25*SCALE}" stroke="#c3d3de" stroke-width=".10"/>')
    for j in range(62):
        y = border_y + j * .25 * SCALE
        parts.append(f'<path d="M{border_x} {y}h{31*.25*DX}" stroke="#c3d3de" stroke-width=".10"/>')
    parts.append(f'<rect x="{border_x}" y="{border_y}" width="{31*.25*DX}" height="{61*.25*SCALE}" fill="none" stroke="#8696a6" stroke-width=".5"/>')
    clip_id = f"grid-{left}"
    parts.append(f'<clipPath id="{clip_id}"><rect x="{border_x}" y="{border_y}" width="{31*.25*DX}" height="{61*.25*SCALE}"/></clipPath>')
    parts.append(f'<g clip-path="url(#{clip_id})">')
    parts.extend(outline(features, lambda lon, lat: point(lon, lat, left)))
    parts.append("</g>")
    for lat in (10, 15, 20):
        x, y = point(101.875, lat, left)
        parts.append(text(x - 22, y + 2, f"{lat}°B", 6.5))
    for lon in (102, 105, 108):
        x, y = point(lon, 8.375, left)
        parts.append(text(x - 6, y + 9, f"{lon}°Đ", 6.5))
    return parts


def legend(x, y, entries):
    parts = []
    for index, (color, label) in enumerate(entries):
        dy = y + 12 * index
        parts.append(f'<rect x="{x}" y="{dy-7}" width="8" height="8" fill="{color}" stroke="#8394a1" stroke-width=".25"/>')
        parts.append(text(x+12, dy, label, 8.5))
    return parts


def write_pdf(name, parts, width=372, height=195):
    svg = f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">'
    svg += '<g font-family="Times New Roman" fill="#172b3e">' + "\n".join(parts) + '</g></svg>'
    with TemporaryDirectory() as folder:
        source = Path(folder) / "map.svg"
        source.write_text(svg, encoding="utf-8")
        subprocess.run(["rsvg-convert", "-f", "pdf", "-o", str(ASSETS / name), str(source)], check=True)


def clean_stats():
    sums, counts, episodes = Counter(), Counter(), Counter()
    clean = DATA / "clean"
    hourly_rows = 0
    for file in sorted((clean / "hourly_pm25_weather.parquet").rglob("*.parquet")):
        table = pq.ParquetFile(file).read(columns=["grid_id", "pm25_ugm3"])
        hourly_rows += table.num_rows
        pm = table["pm25_ugm3"]
        table = table.filter(pc.fill_null(pc.is_finite(pm), False))
        summary = table.group_by("grid_id").aggregate([("pm25_ugm3", "sum"), ("pm25_ugm3", "count")])
        columns = ("grid_id", "pm25_ugm3_sum", "pm25_ugm3_count")
        for key, total, count in zip(*(summary[name].to_pylist() for name in columns)):
            sums[key] += total
            counts[key] += count
    for file in sorted((clean / "high_pm25_episodes.parquet").rglob("*.parquet")):
        episodes.update(pq.ParquetFile(file).read(columns=["grid_id"])["grid_id"].to_pylist())
    assert hourly_rows == 23_831_424 and sum(counts.values()) == 23_830_518
    assert sum(episodes.values()) == 78_584 and len(counts) == 453
    return {key: sums[key] / count for key, count in counts.items()}, episodes


def sample_map(mask_path, features):
    def project(lon, lat):
        return 22 + (lon - 101.625) * 7.2, 5 + (24.125 - lat) * 7.5

    with mask_path.open(newline="", encoding="utf-8") as source:
        selected = [row for row in csv.DictReader(source) if row["in_vietnam"] == "true"]
    assert len(selected) == len({r["grid_id"] for r in selected}) == 814
    assert sum(bool(r["province_name"]) for r in selected) == 453
    assert all(101.75 <= float(r["lon"]) <= 118.25 and
               4.25 <= float(r["lat"]) <= 24 for r in selected)
    colors = {"land": "#14746d", "samples": "#b14b28"}
    parts = ['<rect x="22" y="5" width="120.6" height="150" fill="#edf6fa" stroke="#8696a6" stroke-width=".5"/>']
    for row in selected:
        x, y = project(float(row["lon"]) - .125, float(row["lat"]) + .125)
        color = colors["land" if row["province_name"] else "samples"]
        parts.append(f'<rect x="{x:.2f}" y="{y:.2f}" width="1.8" height="1.875" fill="{color}" shape-rendering="crispEdges"/>')
    parts.append('<clipPath id="sample-grid"><rect x="22" y="5" width="120.6" height="150"/></clipPath>')
    parts.append('<g clip-path="url(#sample-grid)">')
    parts.extend(outline(features, project))
    parts.append('</g>')
    for lat in (5, 10, 15, 20):
        x, y = project(101.625, lat)
        parts.append(text(x - 19, y + 2, f"{lat}°B", 6.5))
    for lon in (102, 106, 110, 114, 118):
        x, y = project(lon, 4.125)
        parts.append(text(x - 7, y + 10, f"{lon}°Đ", 6.5))
    parts.extend(legend(149, 15, [(colors["land"], "453 ô gốc"), (colors["samples"], "361 ô mới")]))
    # Dùng cùng hệ tọa độ để các cạnh ô gốc khớp với lưới mở rộng.
    x, y = project(101.875, 23.625)
    parts.append(f'<rect x="{x}" y="{y}" width="{7.75*7.2}" height="{15.25*7.5}" fill="none" stroke="#23364b" stroke-width=".75" stroke-dasharray="3 2"/>')
    parts.append('<path d="M149 40h12" stroke="#23364b" stroke-width=".75" stroke-dasharray="3 2"/>')
    parts.append(text(164, 43, "Khung cũ", 8.5))
    centers = {(float(r["lon"]), float(r["lat"])) for r in selected}
    for lon, lat, label, label_y in ((112.25, 16.5, "QĐ. Hoàng Sa", 62),
                                      (114.25, 10.0, "QĐ. Trường Sa", 112)):
        assert (lon, lat) in centers
        x, y = project(lon, lat)
        parts.append(f'<path d="M{x} {y}L145 {label_y-3}h4" fill="none" stroke="#23364b" stroke-width=".6"/>')
        parts.append(text(151, label_y, label, 8.4, True))
    write_pdf("map-land-island-sample.pdf", parts, width=227, height=168)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sample-mask", type=Path, help="Render the experimental mask map")
    args = parser.parse_args()
    features = json.loads((DATA / "reference/vn_adm1.geojson").read_text())["features"]
    if args.sample_mask:
        sample_map(args.sample_mask, features)
        return
    with (DATA / "reference/vn_grid_mask.csv").open() as source:
        rows = list(csv.DictReader(source))
    land = [r for r in rows if r["in_vietnam"] == "true"]
    centers = {(float(r["lon"]), float(r["lat"])) for r in rows}
    assert len(rows) == 1891 and len(land) == 453
    assert centers == {(102 + i/4, 8.5 + j/4) for i in range(31) for j in range(61)}
    retained = "#14746d"
    excluded = "#e4ebf2"
    first = panel(28, "Tầng 1 · Khung bao", "1.891 ô trước lọc", rows, features, lambda r: excluded)
    second = panel(218, "Tầng 2 · Lọc đất liền", "453 ô sau lọc", rows, features,
                   lambda r: retained if r["in_vietnam"] == "true" else excluded)
    write_pdf("map-grid-tiers.pdf", first + second + legend(106, 45, [(excluded, "Ô đầu vào")])
              + legend(296, 45, [(retained, "Giữ (453 ô)"), (excluded, "Loại (1.438 ô)")]))
    pm, episodes = clean_stats()
    assert set(pm) == {r["grid_id"] for r in land} and set(episodes) <= set(pm)
    pm_limits = (25, 50, 75, 100)
    episode_limits = (1, 100, 300, 500)
    first = panel(28, "PM2.5 trung bình", "µg/m³ · giờ hợp lệ", land, features,
                  lambda r: COLORS[sum(pm[r["grid_id"]] >= limit for limit in pm_limits)])
    second = panel(218, "Số đợt bụi cao", "Số đợt trên mỗi ô", land, features,
                   lambda r: COLORS[sum(episodes[r["grid_id"]] >= limit for limit in episode_limits)])
    write_pdf("map-pm25-episodes.pdf",
              first + second + legend(106, 45, zip(COLORS, ["<25", "25-<50", "50-<75", "75-<100", "≥100"]))
              + legend(296, 45, zip(COLORS, ["0", "1-99", "100-299", "300-499", "≥500"])))


if __name__ == "__main__":
    main()
