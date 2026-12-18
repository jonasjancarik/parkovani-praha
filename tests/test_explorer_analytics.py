from datetime import date
import sys
from pathlib import Path

import pandas as pd

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from web_app.explorer_analytics import ForecastSettings, _forecast, build_overview_analytics
from web_app.explorer_data import ExplorerFilters


def analytics_sample() -> pd.DataFrame:
    rows = []
    for month, permit_growth in [("2025-01-31", 0), ("2025-02-28", 10), ("2025-03-31", 20)]:
        for zone, district, zsj, zone_type, base_permits in [
            ("A", "P01", "Z1", "RES", 100),
            ("B", "P02", "Z2", "MIX", 80),
        ]:
            for cast_dne in ["den", "noc"]:
                rows.append(
                    {
                        "kod_useku": zone,
                        "date": month,
                        "mestska_cast": district,
                        "kod_zsj": zsj,
                        "naz_zsj": f"Oblast {zsj}",
                        "typ_zony": zone_type,
                        "cast_dne": cast_dne,
                        "POP_CELKEM": base_permits + permit_growth,
                        "parkovacich_mist_v_zps": 100,
                        "pop_rezidentska": base_permits + permit_growth,
                        "pop_vlastnicka": 0,
                        "pop_abonentska": 0,
                        "pop_prenosna": 0,
                        "pop_carsharing": 0,
                        "pop_ekologicka": 0,
                        "pop_ostatni": 0,
                        "pop_socialni": 0,
                        "rezidentska": 50,
                        "vlastnicka": 5,
                        "abonentska": 10,
                        "navstevnici": 20 if cast_dne == "den" else 10,
                        "ostatni": 2,
                        "socialni": 1,
                    }
                )
    frame = pd.DataFrame(rows)
    frame["date"] = pd.to_datetime(frame["date"])
    return frame


def test_overview_analytics_covers_all_original_questions() -> None:
    payload = build_overview_analytics(
        analytics_sample(),
        ExplorerFilters(cast_dne=("den", "noc"), zone_types=("RES", "MIX")),
    )

    assert set(payload) == {
        "zone_mix",
        "parker_share_by_district",
        "spaces_by_zone",
        "permits_by_type",
        "parkers_by_type",
        "zsj_changes",
        "zsj_pressure",
        "zsj_pressure_alternatives",
        "forecast",
    }
    assert {row["zone_type"] for row in payload["zone_mix"]} == {"RES", "MIX"}
    assert len(payload["zsj_changes"]) == 2
    assert {row["kind"] for row in payload["forecast"]} == {"Skutečnost", "Predikce"}


def test_overview_analytics_respects_district_filter() -> None:
    payload = build_overview_analytics(
        analytics_sample(),
        ExplorerFilters(
            start=date(2025, 1, 1),
            end=date(2025, 3, 31),
            districts=("P01",),
            zone_types=("RES", "MIX"),
        ),
    )

    assert {row["district"] for row in payload["parker_share_by_district"]} == {"P01"}
    assert {row["district"] for row in payload["forecast"]} == {"P01"}


def test_invariant_analytics_ignore_uneven_time_of_day_coverage() -> None:
    frame = analytics_sample()
    frame = frame[
        ~(
            (frame["kod_useku"] == "B")
            & (frame["cast_dne"] == "noc")
            & (frame["date"] == pd.Timestamp("2025-01-31"))
        )
    ]

    payload = build_overview_analytics(
        frame,
        ExplorerFilters(cast_dne=("noc",), zone_types=("RES", "MIX")),
    )

    january_spaces = [
        row["value"] for row in payload["spaces_by_zone"]
        if row["date"] == "2025-01-31"
    ]
    january_parkers = [
        row["value"] for row in payload["parkers_by_type"]
        if row["date"] == "2025-01-31" and row["series"] == "Rezidenti"
    ]
    assert sum(january_spaces) == 200
    assert january_parkers == [50]


def test_forecast_uses_elapsed_months_when_history_has_gaps() -> None:
    pressure = pd.DataFrame(
        [
            {"date": pd.Timestamp("2025-01-31"), "mestska_cast": "P01", "value": 1.0},
            {"date": pd.Timestamp("2025-03-31"), "mestska_cast": "P01", "value": 3.0},
        ]
    )

    rows = _forecast(pressure, ForecastSettings(history_months=24, horizon_months=1))
    forecast = next(row for row in rows if row["kind"] == "Predikce")

    assert forecast["date"] == "2025-04-30"
    assert forecast["value"] == 4.0


def test_localities_merge_mixed_identifiers_and_keep_unmapped_in_district_totals():
    frame = analytics_sample()
    frame["kod_zsj"] = frame["kod_useku"].map({"A": 127183.0, "B": "127183.0"})
    frame["naz_zsj"] = "Albertov"
    unknown = frame[frame.kod_useku == "A"].assign(
        kod_useku="X", kod_zsj="UNMAPPED-X", naz_zsj="Nezařazený úsek X",
        POP_CELKEM=1000, parkovacich_mist_v_zps=1,
    )
    frame = pd.concat([frame, unknown], ignore_index=True)
    data = build_overview_analytics(frame, ExplorerFilters())
    assert len(data["zsj_changes"]) == 1
    assert len(data["zsj_pressure"]) == 3
    first = data["zsj_pressure"][0]
    assert first["code"] == "127183"
    assert first["name"] == "Albertov"
    assert first["spaces"] == 200
    assert first["permits"] == 180
    assert first["value"] == 0.9
    assert first["district"] is None
    assert sum(r["spaces"] for r in data["zone_mix"]) == 201
    filtered = build_overview_analytics(frame, ExplorerFilters(districts=("P01",)))
    assert filtered["zsj_pressure"][0]["spaces"] == 100
    assert filtered["zsj_pressure"][0]["district"] == "P01"
    assert filtered["forecast"][0]["value"] == round(1100 / 101, 3)


def test_no_locality_rankings_when_only_unassigned_sections_match():
    data = build_overview_analytics(
        analytics_sample().assign(kod_zsj="UNMAPPED-X"), ExplorerFilters()
    )
    assert data["zsj_pressure"] == data["zsj_changes"] == []
    assert data["forecast"]


def test_locality_minimum_applies_only_to_the_ranking_month():
    frame = analytics_sample()
    latest = frame.date.eq(frame.date.max())
    frame.loc[~latest, "parkovacich_mist_v_zps"] = 10
    frame.loc[latest & frame.kod_useku.eq("A"), "parkovacich_mist_v_zps"] = 50
    frame.loc[latest & frame.kod_useku.eq("B"), "parkovacich_mist_v_zps"] = 7
    data = build_overview_analytics(frame, ExplorerFilters())
    assert [r["spaces"] for r in data["zsj_pressure"]] == [10, 10, 50]
    variants = data["zsj_pressure_alternatives"]
    assert {r["code"] for r in variants["0"]} == {"Z1", "Z2"}
    assert variants["100"] == variants["200"] == []
    assert len(data["zsj_changes"]) == 2
    assert len(data["forecast"]) > 0
    # A formerly large area must not be ranked when it shrinks below the limit.
    frame.loc[~latest, "parkovacich_mist_v_zps"] = 200
    assert build_overview_analytics(frame, ExplorerFilters())["zsj_pressure_alternatives"]["200"] == []


def test_map_metrics_use_one_month_weight_capacity_and_exclude_empty_spaces():
    from web_app.explorer_analytics import map_metrics
    import pytest

    frame = pd.DataFrame([
        dict(date=pd.Timestamp(month), kod_useku=code, kod_zsj="001", typ_zony="RES",
             cast_dne=period, parkovacich_mist_v_zps=spaces, POP_CELKEM=permits,
             obsazenost=occupancy, navstevnici_neplatici=unpaid,
             soucet_vsech_typu=parked + 5, volna_mista=5)
        for month, code, period, spaces, permits, occupancy, unpaid, parked in [
            ("2025-01-31", "A", "den", 20, 200, 1, 15, 20),
            ("2025-02-28", "A", "den", 10, 15, 0.5, 1, 5),
            ("2025-02-28", "A", "noc", 10, 15, 1.1, 0, 11),
            ("2025-02-28", "B", "den", 30, 25, 1, 2, 30),
            ("2025-02-28", "C", "noc", 0, 0, 0, 0, 0),
        ]
    ])
    result = map_metrics(frame, ExplorerFilters(cast_dne=("den",)))
    assert result["date"] == "2025-02-28"
    assert result["localities"]["001"] == pytest.approx(dict(pressure=1, occupancy=0.875, unpaid=3/35))
    assert "C" not in result["sections"]
    night = map_metrics(frame, ExplorerFilters(cast_dne=("noc",)))
    assert night["sections"]["B"] == dict(pressure=25/30, occupancy=None, unpaid=None)
    assert night["localities"]["001"] == pytest.approx(dict(pressure=1, occupancy=1.1, unpaid=0))
    assert map_metrics(frame, ExplorerFilters())["sections"]["A"]["unpaid"] == 1/16
