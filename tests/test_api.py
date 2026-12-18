import asyncio
import sys
from pathlib import Path

import pandas as pd
from fastapi import Response

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from web_app import api


def test_health_checks_loaded_parking_data(monkeypatch) -> None:
    frame = pd.DataFrame(
        [
            {
                "date": pd.Timestamp("2026-06-30"),
                "kod_useku": "P1-A",
                "POP_CELKEM": 10,
                "parkovacich_mist_v_zps": 8,
            }
        ]
    )
    monkeypatch.setattr(api, "parking_data", lambda: frame)
    response = Response()

    assert api.health(response) == {
        "status": "ok",
        "rows": 1,
        "latest_date": "2026-06-30",
    }
    assert response.status_code == 200


def test_health_rejects_incomplete_parking_data(monkeypatch) -> None:
    monkeypatch.setattr(api, "parking_data", lambda: pd.DataFrame({"date": []}))
    response = Response()

    assert api.health(response) == {
        "status": "error",
        "detail": "parking data are incomplete",
    }
    assert response.status_code == 503


def test_overview_reports_the_loaded_parking_data(monkeypatch) -> None:
    frame = pd.DataFrame(
        [
            {
                "date": pd.Timestamp(month),
                "kod_useku": "P1-A",
                "mestska_cast": "P01",
                "typ_zony": "RES",
                "cast_dne": "den",
                "POP_CELKEM": permits,
                "parkovacich_mist_v_zps": 1000,
            }
            for month, permits in [("2025-06-30", 1200), ("2026-06-30", 1500)]
        ]
    )
    monkeypatch.setattr(api, "parking_data", lambda: frame)
    api.city_overview_payload.cache_clear()

    payload = api.city_overview()
    api.city_overview_payload.cache_clear()

    assert payload["latest_date"] == "2026-06-30"
    assert payload["city"]["permits_per_space"] == 1.5
    assert payload["city"]["compared_with"] == "2025-06-30"


def test_frontend_pages_are_revalidated_but_assets_are_not(tmp_path) -> None:
    (tmp_path / "assets").mkdir()
    (tmp_path / "index.html").write_text("<html></html>")
    (tmp_path / "assets" / "index-abc.js").write_text("")
    files = api.FrontendFiles(directory=tmp_path, html=True)
    scope = {"type": "http", "method": "GET", "headers": [], "path": "/"}

    page = asyncio.run(files.get_response("", scope))
    asset = asyncio.run(files.get_response("assets/index-abc.js", scope))

    assert page.headers["cache-control"] == "no-cache"
    assert "cache-control" not in asset.headers


def test_map_respects_the_chart_selection_and_missing_section_shapes(monkeypatch):
    from datetime import date
    from types import SimpleNamespace
    from shapely.geometry import box
    import pytest
    from fastapi import HTTPException

    frame = pd.DataFrame([
        dict(kod_useku=code, kod_zsj="001234", naz_zsj="Test", date=pd.Timestamp(month),
             mestska_cast=district, typ_zony=kind, cast_dne=period,
             parkovacich_mist_v_zps=spaces, POP_CELKEM=20)
        for code, district, kind, spaces in [
            ("A", "P01", "RES", 50), ("B", "P01", "RES", 5),
            ("C", "P01", "MIX", 9), ("D", "P02", "RES", 14),
        ]
        for month in ["2026-01-31", "2026-02-28"]
        if code != "B" or month == "2026-02-28"
        for period in ["den", "noc"]
    ])
    monkeypatch.setattr(api, "parking_data", lambda: frame)
    monkeypatch.setattr(api, "locality_shapes", lambda: {"001234": {"type": "Polygon"}})
    monkeypatch.setattr(api, "zone_index", lambda: {"A": SimpleNamespace(geometry=box(0, 0, 1, 1))})
    selection = dict(district=["P01"], zone_type=["RES"])
    result = api.locality_map("001234", **selection)
    assert (result["spaces"], result["permits"]) == (55, 40)
    assert result["sections"][0]["geometry"]["type"] == "Polygon"
    assert result["sections"][1]["geometry"] is None
    assert api.locality_map("001234", section=["B"], zsj=["001234"], **selection)["spaces"] == 5
    with pytest.raises(HTTPException):
        api.locality_map("001234", zsj=["000000"], **selection)
    places = api.place_options.__wrapped__(None, date(2026, 1, 31), ("RES",))
    assert sorted(places) == [["P01", "001234", "Test", "A"], ["P02", "001234", "Test", "D"]]
    assert api.locality_map("001234", same_zones=True, **selection)["spaces"] == 50
    assert api.locality_map("001234", at=date(2026, 1, 31), **selection)["spaces"] == 50
    with pytest.raises(HTTPException) as exc:
        api.locality_map("001234", at=date(2025, 1, 31), **selection)
    assert exc.value.status_code == 404
