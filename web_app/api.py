from __future__ import annotations

import json
import sys
from datetime import date
from functools import lru_cache
from pathlib import Path
from typing import Annotated

import pandas as pd
from fastapi import FastAPI, HTTPException, Query, Response
from fastapi.staticfiles import StaticFiles
from shapely.geometry import mapping

WEB_APP_DIR = Path(__file__).resolve().parent
if str(WEB_APP_DIR) not in sys.path:
    sys.path.insert(0, str(WEB_APP_DIR))

from address_logic import DEFAULT_RADIUS_M, MAX_RADIUS_M, MIN_RADIUS_M  # noqa: E402
from address_report import (  # noqa: E402
    LAT_RANGE,
    LON_RANGE,
    address_options,
    build_address_report,
    point_label,
    search_address,
)
from city_overview import build_city_overview  # noqa: E402
from config import ZONES_SNAPSHOT_PATH  # noqa: E402
from data import last_download_date, load_parking_data  # noqa: E402
from explorer_analytics import build_overview_analytics, map_metrics  # noqa: E402
from explorer_data import (  # noqa: E402
    _filter_rows, _rounded_or_none, build_explorer_payload, canonical_zone_month_rows, make_filters,
)
from geo import GeocodingError, load_zone_index, load_zsj_mapping  # noqa: E402


app = FastAPI(title="Parkování Praha API", version="0.1.0")


@lru_cache(maxsize=1)
def parking_data() -> pd.DataFrame:
    return load_parking_data()


@app.get("/api/health")
def health(response: Response) -> dict[str, str | int]:
    try:
        data = parking_data()
        required = {
            "date",
            "kod_useku",
            "POP_CELKEM",
            "parkovacich_mist_v_zps",
        }
        missing = required.difference(data.columns)
        if data.empty or missing:
            response.status_code = 503
            return {"status": "error", "detail": "parking data are incomplete"}
        return {
            "status": "ok",
            "rows": len(data),
            "latest_date": data["date"].max().date().isoformat(),
        }
    except Exception:
        response.status_code = 503
        return {"status": "error", "detail": "parking data are unavailable"}


@lru_cache(maxsize=8)
def place_options(start, end, zone_types):
    # Keep neighbouring choices available when narrowing the geographic selection.
    columns = ["mestska_cast", "kod_zsj", "naz_zsj", "kod_useku"]
    data = parking_data()
    filters = make_filters(start, end, None, None, list(zone_types))
    rows = _filter_rows(data[columns + ["date", "typ_zony"]], filters)
    places = rows[columns].dropna(subset=["kod_useku"]).drop_duplicates().fillna("")
    return places.values.tolist()


@lru_cache(maxsize=16)
def explorer_payload(filters) -> dict:
    data = parking_data()
    payload = build_explorer_payload(data, filters)
    payload["options"]["places"] = place_options(filters.start, filters.end, filters.zone_types)
    payload["analytics"] = build_overview_analytics(data, filters)
    return payload


@app.get("/api/explorer")
def explorer(
    start: date | None = None,
    end: date | None = None,
    cast_dne: list[str] | None = Query(default=None),
    district: list[str] | None = Query(default=None),
    zone_type: list[str] | None = Query(default=None),
    same_zones: bool = False,
    zsj: Annotated[list[str] | None, Query()] = None,
    section: Annotated[list[str] | None, Query()] = None,
) -> dict:
    filters = make_filters(start, end, cast_dne, district, zone_type, same_zones, zsj, section)
    return explorer_payload(filters)


@lru_cache(maxsize=1)
def city_overview_payload() -> dict:
    return build_city_overview(parking_data(), last_download_date())


@app.get("/api/overview")
def city_overview() -> dict:
    return city_overview_payload()


@lru_cache(maxsize=1)
def zone_index():
    return load_zone_index()


@lru_cache(maxsize=1)
def locality_shapes() -> dict:
    return json.loads((WEB_APP_DIR / "assets" / "zsj.json").read_text(encoding="utf-8"))


@lru_cache(maxsize=8)
def cached_map_metrics(filters):
    return map_metrics(parking_data(), filters)


@app.get("/api/explorer/map/metrics")
def explorer_map_metrics(
    start: date | None = None,
    end: date | None = None,
    cast_dne: list[str] | None = Query(default=None),
    district: list[str] | None = Query(default=None),
    zone_type: list[str] | None = Query(default=None),
    same_zones: bool = False,
) -> dict:
    return cached_map_metrics(make_filters(start, end, cast_dne, district, zone_type, same_zones))


@app.get("/api/explorer/map/localities")
def map_localities() -> dict:
    return locality_shapes()


@app.get("/api/explorer/map/sections")
@lru_cache(maxsize=1)
def map_sections() -> dict:
    features = json.loads(ZONES_SNAPSHOT_PATH.read_text(encoding="utf-8"))["features"]
    return {feature["properties"]["CODE"]: feature["geometry"] for feature in features}


@app.get("/api/localities/{code}")
def locality_map(
    code: str,
    at: date | None = None,
    start: date | None = None,
    end: date | None = None,
    district: list[str] | None = Query(default=None),
    zone_type: list[str] | None = Query(default=None),
    same_zones: bool = False,
    zsj: Annotated[list[str] | None, Query()] = None,
    section: Annotated[list[str] | None, Query()] = None,
) -> dict:
    boundary = locality_shapes().get(code)
    if boundary is None:
        raise HTTPException(status_code=404, detail="Unknown locality")
    filters = make_filters(start, end, None, district, zone_type, same_zones, zsj, section)
    data = parking_data()
    # Membership in a stable cohort depends on the whole selection, before zooming in.
    if same_zones:
        data = _filter_rows(data, filters, apply_cast_dne=False)
    rows = data[data["kod_zsj"] == code]
    if not same_zones:
        rows = _filter_rows(rows, filters, apply_cast_dne=False)
    month = pd.Timestamp(at) if at else rows["date"].max()
    rows = canonical_zone_month_rows(rows[rows["date"] == month])
    if rows.empty:
        raise HTTPException(status_code=404, detail="No observations in this selection")
    index = zone_index()
    sections = []
    for row in rows.itertuples(index=False):
        zone = index.get(row.kod_useku)
        sections.append({
            "code": row.kod_useku,
            "zone_type": row.typ_zony,
            "spaces": _rounded_or_none(row.parkovacich_mist_v_zps),
            "permits": _rounded_or_none(row.POP_CELKEM),
            "geometry": mapping(zone.geometry) if zone else None,
        })
    return {
        "name": rows["naz_zsj"].iloc[0],
        "date": month.date().isoformat(),
        "geometry_date": parking_data()["date"].max().date().isoformat(),
        "boundary": boundary,
        "sections": sections,
        "spaces": _rounded_or_none(rows["parkovacich_mist_v_zps"].sum(min_count=1)),
        "permits": _rounded_or_none(rows["POP_CELKEM"].sum(min_count=1)),
    }


@lru_cache(maxsize=1)
def zsj_mapping() -> dict:
    return load_zsj_mapping()


@app.get("/api/address/options")
def address_report_options() -> dict:
    return address_options(parking_data())


@app.get("/api/address/search")
def address_search(q: str = Query(min_length=3, max_length=120)) -> dict:
    if not address_options(parking_data())["search_available"]:
        raise HTTPException(status_code=503, detail="address search is not configured")
    try:
        result = search_address(q.strip())
    except GeocodingError:
        raise HTTPException(status_code=502, detail="address search failed") from None
    if not result:
        raise HTTPException(status_code=404, detail="address not found")
    return result


@lru_cache(maxsize=64)
def address_report_payload(
    lon: float, lat: float, radius: int, cast_dne: str | None, label: str | None
) -> dict | None:
    return build_address_report(
        parking_data(),
        zone_index(),
        zsj_mapping(),
        lon=lon,
        lat=lat,
        radius_m=radius,
        cast_dne=cast_dne,
        label=label or point_label(lon, lat),
    )


@app.get("/api/address/report")
def address_report(
    lon: float = Query(ge=LON_RANGE[0], le=LON_RANGE[1]),
    lat: float = Query(ge=LAT_RANGE[0], le=LAT_RANGE[1]),
    radius: int = Query(default=DEFAULT_RADIUS_M, ge=MIN_RADIUS_M, le=MAX_RADIUS_M),
    cast_dne: str | None = None,
    label: str | None = Query(default=None, max_length=160),
) -> dict:
    options = address_options(parking_data())
    if cast_dne not in options["cast_dne"]:
        cast_dne = options["default_cast_dne"]
    payload = address_report_payload(round(lon, 6), round(lat, 6), radius, cast_dne, label)
    if payload is None:
        raise HTTPException(status_code=404, detail="no parking zone found")
    return payload


class FrontendFiles(StaticFiles):
    """The built frontend; pages are always revalidated, hashed assets are not.

    A cached index.html would keep loading the previous bundle after a deploy,
    and that bundle may not understand the current API.
    """

    async def get_response(self, path: str, scope):
        response = await super().get_response(path, scope)
        if not path.startswith("assets/"):
            response.headers["Cache-Control"] = "no-cache"
        return response


FRONTEND_DIST = WEB_APP_DIR.parent / "frontend" / "dist"
if FRONTEND_DIST.is_dir():
    app.mount("/", FrontendFiles(directory=FRONTEND_DIST, html=True), name="frontend")
