from __future__ import annotations

import pandas as pd

try:
    from .explorer_analytics import PARKER_TYPES, _district_pressure
    from .explorer_data import (
        ExplorerFilters,
        _filter_rows,
        _unique_zone_months,
        monthly_records,
        monthly_totals,
        parker_counts,
        zones_present_throughout,
    )
except ImportError:  # The API imports these modules directly from web_app.
    from explorer_analytics import PARKER_TYPES, _district_pressure
    from explorer_data import (
        ExplorerFilters,
        _filter_rows,
        _unique_zone_months,
        monthly_records,
        monthly_totals,
        parker_counts,
        zones_present_throughout,
    )


# Districts with only a handful of paid-parking spaces would lead or close the
# ranking with ratios that say nothing about the district as a whole.
MIN_RANKED_SPACES = 1000
PARKER_PERIODS = ("den", "noc")
PARKER_PARTS = {"Rezidenti": ["rezidenti", "rezidenti se sociálním oprávněním"]}


def _same_month_a_year_earlier(dates: pd.Series, latest: pd.Timestamp) -> pd.Timestamp | None:
    target = latest.to_period("M") - 12
    matches = dates[dates.dt.to_period("M") == target]
    return matches.max() if not matches.empty else None


def _relative_change(current: float | None, previous: float | None) -> float | None:
    if current is None or previous is None or not previous:
        return None
    return (current - previous) / previous


def _city(series: list[dict]) -> dict | None:
    if not series:
        return None
    dates = pd.to_datetime(pd.Series([row["date"] for row in series]))
    latest = series[-1]
    earlier_date = _same_month_a_year_earlier(dates, dates.iloc[-1])
    earlier = (
        next(row for row in series if row["date"] == earlier_date.date().isoformat())
        if earlier_date is not None else None
    )
    ratio = latest["permits_per_space"]
    earlier_ratio = earlier["permits_per_space"] if earlier else None
    return {
        "permits": latest["permits"],
        "spaces": latest["spaces"],
        "permits_per_space": ratio,
        "compared_with": earlier["date"] if earlier else None,
        "permits_change": _relative_change(latest["permits"], earlier and earlier["permits"]),
        "spaces_change": _relative_change(latest["spaces"], earlier and earlier["spaces"]),
        "permits_per_space_year_ago": earlier_ratio,
        "ratio_change": (
            round(ratio - earlier_ratio, 3)
            if ratio is not None and earlier_ratio is not None else None
        ),
    }


def _districts(base: pd.DataFrame) -> list[dict]:
    pressure = _district_pressure(base)
    if pressure.empty:
        return []
    latest_date = pressure["date"].max()
    latest = pressure[
        (pressure["date"] == latest_date)
        & (pressure["parkovacich_mist_v_zps"] >= MIN_RANKED_SPACES)
    ].sort_values("value", ascending=False)
    earlier_date = _same_month_a_year_earlier(pressure["date"], latest_date)
    earlier = (
        pressure[pressure["date"] == earlier_date].set_index("mestska_cast")["value"]
        if earlier_date is not None else pd.Series(dtype=float)
    )
    rows = []
    for row in latest.itertuples(index=False):
        previous = earlier.get(row.mestska_cast)
        rows.append(
            {
                "district": row.mestska_cast,
                "permits": round(float(row.POP_CELKEM)),
                "spaces": round(float(row.parkovacich_mist_v_zps)),
                "permits_per_space": round(float(row.value), 3),
                "ratio_change": (
                    round(float(row.value) - float(previous), 3)
                    if previous is not None and pd.notna(previous) else None
                ),
            }
        )
    return rows


def _parkers(scoped: pd.DataFrame) -> list[dict]:
    """Compare only unambiguous day/night pairs in the latest available month."""
    if scoped.empty or "obsazenost" not in scoped:
        return []
    capacity = "parkovacich_mist_v_zps"
    latest = scoped["date"].max()
    month = scoped[scoped["date"].eq(latest) & scoped["cast_dne"].isin(PARKER_PERIODS)]
    unique = ~month.duplicated(["kod_useku", "cast_dne"], keep=False)
    valid = month.loc[
        unique & month["kod_useku"].notna() & month[capacity].gt(0)
        & month["obsazenost"].between(0, float("inf"), inclusive="left")
    ]
    # A section qualifies only when both periods have the same positive capacity.
    paired = valid[valid.duplicated(["kod_useku", capacity], keep=False)]
    if paired.empty:
        return []

    periods = []
    for period in PARKER_PERIODS:
        by_zone = parker_counts(paired[paired["cast_dne"] == period])
        spaces = by_zone[capacity].sum()
        occupied = (by_zone["obsazenost"] * by_zone[capacity]).sum()
        totals = pd.Series({name: by_zone[key].sum() for name, key in PARKER_TYPES.items() if key in by_zone})
        if "Sociální" in totals:
            totals["Rezidenti"] = totals.get("Rezidenti", 0) + totals.pop("Sociální")
        total = float(totals.sum())
        periods.append(
            {
                "period": period,
                "zones": len(by_zone),
                "spaces": int(spaces),
                "occupancy": float(occupied / spaces),
                "date": latest.date().isoformat(),
                "groups": [
                    {
                        "series": label,
                        "value": round(float(value)),
                        "share": float(value) / total,
                        "parts": PARKER_PARTS.get(label, [label]),
                    }
                    for label, value in totals.sort_values(ascending=False).items()
                ] if total > 0 else [],
            }
        )
    return periods


def _permit_series(base: pd.DataFrame) -> list[dict]:
    return monthly_records(monthly_totals(base).dropna(subset=["POP_CELKEM"]))


def _trend(base: pd.DataFrame, city: list[dict]) -> dict | None:
    if not city:
        return None
    period = base[base["date"] >= pd.Timestamp(city[0]["date"])]
    zones = zones_present_throughout(period)
    series = _permit_series(period[period["kod_useku"].isin(zones)])
    if not series:
        return None
    current_spaces = city[-1]["spaces"]
    spaces = series[-1]["spaces"]
    return {
        "series": series,
        "zones": len(zones),
        "spaces": spaces,
        "share_of_spaces": spaces / current_spaces if current_spaces else None,
    }


def build_city_overview(df: pd.DataFrame, downloaded_on: str | None = None) -> dict:
    """Citywide figures for the overview page, using the explorer's default selection."""
    scoped = _filter_rows(df, ExplorerFilters(), apply_cast_dne=False)
    base = _unique_zone_months(scoped)
    series = _permit_series(base)
    return {
        "latest_date": series[-1]["date"] if series else None,
        "downloaded_on": downloaded_on,
        "city": _city(series),
        "trend": _trend(base, series),
        "districts": _districts(base),
        "min_ranked_spaces": MIN_RANKED_SPACES,
        "parkers": _parkers(scoped),
    }
