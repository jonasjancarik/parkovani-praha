import sys
from pathlib import Path

import geopandas as gpd
import pandas as pd
from shapely.geometry import MultiPolygon, box

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from src import mapping
from src.mapping import dominant_area


def test_largest_overlap_uses_every_part_and_ignores_order():
    areas = gpd.GeoDataFrame(
        {"KOD": ["001", "002"], "NAZEV": ["West", "East"]},
        geometry=[box(0, 0, 5, 5), box(5, 0, 10, 5)], crs=5514,
    )
    section = MultiPolygon([box(1, 0, 3, 1), box(5, 0, 9, 2)])
    assert dominant_area(section, areas) == ("002", "East", 0.8)
    assert dominant_area(section, areas.iloc[::-1]) == ("002", "East", 0.8)
    assert dominant_area(box(4, 1, 6, 2), areas) is None
    assert dominant_area(box(10, 0, 11, 1), areas) is None
    assert dominant_area(box(20, 0, 21, 1), areas) is None


def test_extend_mapping_keeps_existing_names_and_districts(monkeypatch, tmp_path):
    areas = gpd.GeoDataFrame(
        {"KOD": ["001"], "NAZEV": ["New name"]}, geometry=[box(0, 0, 5, 5)], crs=5514,
    )
    existing = pd.DataFrame([dict(
        code="P1-A", kod_zsj="001", naz_zsj="Original", mestska_cast="P01", overlap="1",
    )])
    missing = pd.DataFrame([
        {"kod_useku": code, "mestska_cast": "P02", "date": "2025-03-31"}
        for code in ["P2-B", "P2-C"]
    ])

    def shapes(directory, month, codes):
        assert month == "202503" and codes == {"P2-B", "P2-C"}
        return gpd.GeoDataFrame(
            {"usek_code": ["P2-B", "P2-C"]},
            geometry=[box(1, 1, 2, 2), box(8, 8, 9, 9)], crs=5514,
        )

    monkeypatch.setattr(mapping.gpd, "read_file", lambda *args, **kwargs: areas)
    monkeypatch.setattr(mapping, "load_month_zones", shapes)
    result = mapping.extend_area_mapping(existing, missing, tmp_path / "areas.zip", tmp_path)
    assert result.code.tolist() == ["P1-A", "P2-B"]
    assert result.kod_zsj.tolist() == ["001", "001"]
    assert result.naz_zsj.tolist() == ["Original", "Original"]
    assert result.mestska_cast.tolist() == ["P01", "P02"]
