import sys
from pathlib import Path

import pandas as pd
import pytest

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from web_app.city_overview import build_city_overview


def overview_sample(months=("2025-03-31", "2026-02-28", "2026-03-31")) -> pd.DataFrame:
    rows = []
    for index, month in enumerate(months):
        for zone, district, spaces, permits in [
            ("A", "P01", 1000, 1500 + 100 * index),
            ("B", "P02", 2000, 2000),
            ("C", "P13", 50, 10),
        ]:
            for cast_dne, residents, visitors in [("den", 50, 40), ("noc", 80, 10)]:
                rows.append(
                    {
                        "kod_useku": zone,
                        "date": month,
                        "mestska_cast": district,
                        "typ_zony": "RES",
                        "cast_dne": cast_dne,
                        "POP_CELKEM": permits,
                        "parkovacich_mist_v_zps": spaces,
                        "obsazenost": residents / 100,
                        "rezidentska": residents,
                        "socialni": 10,
                        "navstevnici": visitors,
                        "navstevnici_platici": visitors - 7,
                        "navstevnici_neplatici": 3,
                        "prenosna": 4,
                    }
                )
    frame = pd.DataFrame(rows)
    frame["date"] = pd.to_datetime(frame["date"])
    return frame


def test_city_figures_compare_with_the_same_month_a_year_earlier() -> None:
    payload = build_city_overview(overview_sample())

    assert payload["latest_date"] == "2026-03-31"
    city = payload["city"]
    assert (city["permits"], city["spaces"]) == (3710, 3050)
    assert city["compared_with"] == "2025-03-31"
    assert city["permits_change"] == pytest.approx(200 / 3510)
    assert city["spaces_change"] == 0
    assert city["ratio_change"] == pytest.approx(3710 / 3050 - 3510 / 3050, abs=0.001)


def test_city_figures_have_no_change_without_a_month_to_compare() -> None:
    payload = build_city_overview(overview_sample(months=("2026-02-28", "2026-03-31")))

    assert payload["city"]["compared_with"] is None
    assert payload["city"]["permits_change"] is None
    assert payload["city"]["ratio_change"] is None
    assert payload["districts"][0]["ratio_change"] is None


def test_district_ranking_leaves_out_districts_with_few_spaces() -> None:
    districts = build_city_overview(overview_sample())["districts"]

    assert [row["district"] for row in districts] == ["P01", "P02"]
    assert districts[0]["permits_per_space"] == 1.7
    assert districts[0]["ratio_change"] == pytest.approx(0.2)
    assert districts[1]["ratio_change"] == 0


def test_parker_shares_are_reported_for_day_and_night() -> None:
    parkers = {row["period"]: row for row in build_city_overview(overview_sample())["parkers"]}

    assert set(parkers) == {"den", "noc"}
    day = {group["series"]: group["share"] for group in parkers["den"]["groups"]}
    night = {group["series"]: group["share"] for group in parkers["noc"]["groups"]}
    assert day == pytest.approx({
        "Rezidenti": 0.6, "Platící návštěvníci": 0.33,
        "Neplatící návštěvníci": 0.03, "Přenosná oprávnění": 0.04,
    })
    assert night["Rezidenti"] == pytest.approx(0.9)
    residents = parkers["den"]["groups"][0]
    assert residents["parts"] == ["rezidenti", "rezidenti se sociálním oprávněním"]


def test_overview_carries_the_download_date() -> None:
    assert build_city_overview(overview_sample(), "2026-10-13")["downloaded_on"] == "2026-10-13"
    assert build_city_overview(overview_sample())["downloaded_on"] is None


def test_trend_follows_only_zones_present_since_permits_are_known() -> None:
    frame = overview_sample()
    # A zone added in the last month must not enter the trend line.
    added = frame[
        (frame["date"] == frame["date"].max()) & (frame["kod_useku"] == "A")
    ].assign(kod_useku="D")
    trend = build_city_overview(pd.concat([frame, added]))["trend"]

    assert [row["spaces"] for row in trend["series"]] == [3050, 3050, 3050]
    assert trend["zones"] == 3
    assert trend["share_of_spaces"] == pytest.approx(3050 / 4050)


def test_parked_cars_include_all_categories_once_and_exclude_empty_spaces() -> None:
    from web_app.explorer_analytics import build_overview_analytics
    from web_app.explorer_data import ExplorerFilters

    frame = overview_sample().assign(
        carsharing=3, ekologicka=5, ostatni=2, prenosna=4, volna_mista=20,
        kod_zsj="1", naz_zsj="Test",
    )
    day = build_city_overview(frame)["parkers"][0]
    groups = {g["series"]: g for g in day["groups"]}
    assert groups["Ostatní"]["value"] == 30
    assert groups["Rezidenti"]["share"] == pytest.approx(60 / 110)
    assert sum(g["value"] for g in groups.values()) == 330
    analytics = build_overview_analytics(frame, ExplorerFilters(cast_dne=("den",)))
    assert all(r["value"] == 30 for r in analytics["parkers_by_type"] if r["series"] == "Ostatní")
    assert {r["series"]: r["value"] for r in analytics["parkers_by_type"] if "návštěvníci" in r["series"]} == {
        "Platící návštěvníci": 99, "Neplatící návštěvníci": 9,
    }
    others = [r for r in analytics["parker_share_by_district"] if r["series"] == "Ostatní"]
    assert len(others) == 3
    assert others[0]["share"] == pytest.approx(10 / 110)


def test_no_capacity_has_no_ratio_or_ranking() -> None:
    payload = build_city_overview(overview_sample().assign(parkovacich_mist_v_zps=0))
    assert payload["city"] is None
    assert payload["trend"] is None
    assert payload["districts"] == []


def test_occupancy_pairs_sections_and_weights_by_the_same_number_of_spaces() -> None:
    frame = overview_sample()
    latest = frame["date"].eq(frame["date"].max())
    frame.loc[latest & frame.kod_useku.eq("B"), "obsazenost"] = 0
    frame.loc[latest & frame.kod_useku.eq("C") & frame.cast_dne.eq("noc"), "obsazenost"] = None
    periods = build_city_overview(frame)["parkers"]
    assert [row["period"] for row in periods] == ["den", "noc"]
    assert [row["occupancy"] for row in periods] == pytest.approx([0.5 / 3, 0.8 / 3])
    for row in periods:
        assert (row["zones"], row["spaces"]) == (2, 3000)
        assert sum(group["value"] for group in row["groups"]) == 200


def test_comparison_rejects_mismatched_capacity_missing_periods_and_duplicate_rows() -> None:
    frame = overview_sample()
    latest = frame["date"].eq(frame["date"].max())
    night = frame.cast_dne.eq("noc")
    frame.loc[latest & night & frame.kod_useku.eq("A"), "parkovacich_mist_v_zps"] = 999
    frame.loc[latest & frame.kod_useku.eq("B"), "parkovacich_mist_v_zps"] = 0
    repeated = frame[latest & night & frame.kod_useku.eq("C")]
    assert build_city_overview(pd.concat([frame, repeated], ignore_index=True))["parkers"] == []
    assert build_city_overview(frame[~(latest & night)])["parkers"] == []
