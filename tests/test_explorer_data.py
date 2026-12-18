from datetime import date
import sys
from pathlib import Path

import pandas as pd
import pytest

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from web_app.explorer_data import ExplorerFilters, build_explorer_payload


def sample_data() -> pd.DataFrame:
    rows = []
    for cast_dne in ["den", "noc"]:
        rows.extend(
            [
                {
                    "kod_useku": "P1-A",
                    "date": "2025-01-31",
                    "mestska_cast": "P01",
                    "typ_zony": "RES",
                    "cast_dne": cast_dne,
                    "POP_CELKEM": 120,
                    "parkovacich_mist_v_zps": 100,
                },
                {
                    "kod_useku": "P1-A",
                    "date": "2025-02-28",
                    "mestska_cast": "P01",
                    "typ_zony": "RES",
                    "cast_dne": cast_dne,
                    "POP_CELKEM": 130,
                    "parkovacich_mist_v_zps": 100,
                },
                {
                    "kod_useku": "P2-A",
                    "date": "2025-02-28",
                    "mestska_cast": "P02",
                    "typ_zony": "MIX",
                    "cast_dne": cast_dne,
                    "POP_CELKEM": 90,
                    "parkovacich_mist_v_zps": 100,
                },
            ]
        )
    frame = pd.DataFrame(rows)
    frame["date"] = pd.to_datetime(frame["date"])
    return frame


def test_explorer_deduplicates_time_of_day_rows() -> None:
    payload = build_explorer_payload(
        sample_data(),
        ExplorerFilters(
            start=date(2025, 1, 1),
            end=date(2025, 2, 28),
            cast_dne=("den", "noc"),
            zone_types=("RES", "MIX"),
        ),
    )

    assert payload["series"][-1] == {
        "date": "2025-02-28",
        "permits": 220,
        "spaces": 200,
        "permits_per_space": 1.1,
    }
    assert [row["district"] for row in payload["districts"]] == ["P01", "P02"]


def test_invariant_totals_ignore_uneven_time_of_day_coverage() -> None:
    frame = sample_data()
    frame = frame[
        ~(
            (frame["kod_useku"] == "P2-A")
            & (frame["cast_dne"] == "noc")
        )
    ]

    payload = build_explorer_payload(
        frame,
        ExplorerFilters(cast_dne=("noc",), zone_types=("RES", "MIX")),
    )

    assert payload["series"][-1] == {
        "date": "2025-02-28",
        "permits": 220,
        "spaces": 200,
        "permits_per_space": 1.1,
    }


def test_explorer_applies_district_filter() -> None:
    payload = build_explorer_payload(
        sample_data(),
        ExplorerFilters(districts=("P01",), zone_types=("RES", "MIX")),
    )

    assert payload["summary"]["permits"] == 130
    assert payload["summary"]["permits_per_space"] == pytest.approx(1.3)
    assert payload["districts"][0]["district"] == "P01"


def test_explorer_change_uses_first_nonzero_permit_month() -> None:
    frame = sample_data()
    frame.loc[frame["date"] == "2025-01-31", "POP_CELKEM"] = 0

    payload = build_explorer_payload(
        frame,
        ExplorerFilters(zone_types=("RES", "MIX")),
    )

    assert payload["summary"]["permits_change"] == 0
    assert payload["summary"]["ratio_change"] == 0


def test_capacity_only_period_returns_partial_payload() -> None:
    frame = sample_data()
    frame["POP_CELKEM"] = None

    payload = build_explorer_payload(
        frame,
        ExplorerFilters(zone_types=("RES", "MIX")),
    )

    assert payload["series"][-1] == {
        "date": "2025-02-28",
        "permits": None,
        "spaces": 200,
        "permits_per_space": None,
    }
    assert payload["summary"]["permits"] is None
    assert payload["summary"]["permits_change"] is None
    assert payload["summary"]["ratio_change"] is None
    assert payload["coverage"] == {
        "permits_available": False,
        "permits_start": None,
        "permits_end": None,
    }


def test_same_zones_leave_out_zones_added_during_the_period() -> None:
    payload = build_explorer_payload(
        sample_data(),
        ExplorerFilters(zone_types=("RES", "MIX"), same_zones=True),
    )

    assert [row["spaces"] for row in payload["series"]] == [100, 100]
    assert [row["permits"] for row in payload["series"]] == [120, 130]
    assert payload["filters"]["same_zones"] is True


def test_same_zones_follow_the_selected_period() -> None:
    payload = build_explorer_payload(
        sample_data(),
        ExplorerFilters(
            start=date(2025, 2, 1),
            zone_types=("RES", "MIX"),
            same_zones=True,
        ),
    )

    assert payload["series"][-1]["spaces"] == 200


def test_explicit_district_comparison_is_not_limited_to_the_citywide_top_five():
    codes = tuple(f"P{number:02}" for number in range(1, 8))
    frame = pd.concat([
        sample_data().iloc[[2]].assign(kod_useku=code + "-A", mestska_cast=code, POP_CELKEM=i)
        for i, code in enumerate(codes, start=1)
    ], ignore_index=True)
    assert len(build_explorer_payload(frame, ExplorerFilters())["districts"]) == 5
    selected = build_explorer_payload(frame, ExplorerFilters(districts=codes[:6]))
    assert [row["district"] for row in selected["districts"]] == list(reversed(codes[:6]))
    assert selected["summary"]["spaces"] == 600


def test_geographic_filters_intersect_and_preserve_leading_zeros():
    data = sample_data().assign(kod_zsj="001234")
    selected = ExplorerFilters(localities=("001234",), sections=("P2-A", "P1-A"), districts=("P02",))
    result = build_explorer_payload(data, selected)
    assert [row["spaces"] for row in result["series"]] == [100]
    assert result["filters"]["localities"] == ["001234"]
    assert build_explorer_payload(data, ExplorerFilters(localities=("1234",)))["series"] == []
    assert build_explorer_payload(data, ExplorerFilters(sections=("P1-A",)))["series"][-1]["permits"] == 130
