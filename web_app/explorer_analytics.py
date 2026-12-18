from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

try:
    from .explorer_data import ExplorerFilters, _filter_rows, canonical_zone_month_rows, parker_counts
except ImportError:  # The API imports these modules directly from web_app.
    from explorer_data import ExplorerFilters, _filter_rows, canonical_zone_month_rows, parker_counts


PERMIT_TYPES = {
    "Rezidentní": "pop_rezidentska",
    "Vlastnická": "pop_vlastnicka",
    # TSK calls these permits "abonentní"; they are issued to businesses.
    "Podnikatelská": "pop_abonentska",
    "Přenosná": "pop_prenosna",
    "Carsharing": "pop_carsharing",
    "Ekologická": "pop_ekologicka",
    "Ostatní": "pop_ostatni",
    "Sociální": "pop_socialni",
}

PARKER_TYPES = {
    "Rezidenti": "rezidentska",
    "Vlastníci": "vlastnicka",
    "Podnikatelé": "abonentska",
    "Platící návštěvníci": "navstevnici_platici",
    "Neplatící návštěvníci": "navstevnici_neplatici",
    "Přenosná oprávnění": "prenosna",
    "Ostatní": "ostatni",
    "Sociální": "socialni",
}


@dataclass(frozen=True)
class ForecastSettings:
    history_months: int = 24
    horizon_months: int = 12


def _available_columns(df: pd.DataFrame, columns: list[str]) -> list[str]:
    return [column for column in columns if column in df.columns]


def _zone_month_values(scoped: pd.DataFrame, measures: list[str]) -> pd.DataFrame:
    metadata = [
        "kod_useku",
        "date",
        "mestska_cast",
        "kod_zsj",
        "naz_zsj",
        "typ_zony",
    ]
    metadata = _available_columns(scoped, metadata)
    measures = _available_columns(scoped, measures)
    if scoped.empty or not measures:
        return pd.DataFrame(columns=metadata + measures)

    aggregations = {column: "first" for column in metadata if column not in {"kod_useku", "date"}}
    aggregations.update({column: "mean" for column in measures})
    return (
        scoped[metadata + measures]
        .groupby(["kod_useku", "date"], as_index=False, dropna=False)
        .agg(aggregations)
    )


def _long_time_series(
    base: pd.DataFrame,
    measures: dict[str, str],
) -> list[dict]:
    columns = _available_columns(base, list(measures.values()))
    if base.empty or not columns:
        return []
    grouped = (
        base.groupby("date", as_index=False)[columns]
        .sum(min_count=1)
        .sort_values("date")
    )
    label_by_column = {column: label for label, column in measures.items()}
    rows: list[dict] = []
    for row in grouped.itertuples(index=False):
        row_dict = row._asdict()
        date_value = row_dict["date"].date().isoformat()
        for column in columns:
            rows.append(
                {
                    "date": date_value,
                    "series": label_by_column[column],
                    "value": (
                        round(float(row_dict[column]))
                        if pd.notna(row_dict[column]) else None
                    ),
                }
            )
    return rows


def _zone_mix(base: pd.DataFrame) -> list[dict]:
    if base.empty:
        return []
    mix = (
        base.groupby(["typ_zony", "kod_useku"], as_index=False)[
            "parkovacich_mist_v_zps"
        ]
        .mean()
        .groupby("typ_zony", as_index=False)["parkovacich_mist_v_zps"]
        .sum()
        .sort_values("parkovacich_mist_v_zps", ascending=False)
    )
    total = float(mix["parkovacich_mist_v_zps"].sum())
    return [
        {
            "zone_type": row.typ_zony,
            "spaces": round(float(row.parkovacich_mist_v_zps)),
            "share": float(row.parkovacich_mist_v_zps) / total if total else 0,
        }
        for row in mix.itertuples(index=False)
    ]


def _parker_share_by_district(base: pd.DataFrame) -> list[dict]:
    columns = _available_columns(base, list(PARKER_TYPES.values()))
    if base.empty or not columns:
        return []
    by_zone = (
        base.groupby(["mestska_cast", "kod_useku"], as_index=False)[columns]
        .mean()
        .groupby("mestska_cast", as_index=False)[columns]
        .sum()
    )
    label_by_column = {column: label for label, column in PARKER_TYPES.items()}
    rows: list[dict] = []
    for row in by_zone.itertuples(index=False):
        row_dict = row._asdict()
        total = sum(float(row_dict[column]) for column in columns)
        if total <= 0:
            continue
        for column in columns:
            value = float(row_dict[column])
            rows.append(
                {
                    "district": row_dict["mestska_cast"],
                    "series": label_by_column[column],
                    "value": round(value),
                    "share": value / total,
                }
            )
    return rows


def _zsj_months(base: pd.DataFrame) -> pd.DataFrame:
    """Aggregate after filtering, once per locality even across district lines."""
    if base.empty or "kod_zsj" not in base:
        return pd.DataFrame()
    # Legacy CSVs contain both numeric codes and strings such as "127183.0".
    codes = base["kod_zsj"].astype("string").str.strip().str.replace(r"^(\d+)\.0+$", r"\1", regex=True)
    known = base.loc[codes.notna() & codes.ne("") & ~codes.str.startswith("UNMAPPED-")].copy()
    known["kod_zsj"] = codes.loc[known.index]
    if known.empty:
        return known

    # A name is a label, never a grouping key. Some ZSJ span two districts.
    localities = known.sort_values("date").groupby("kod_zsj")
    names = localities["naz_zsj"].last()
    districts = localities["mestska_cast"].first().where(localities["mestska_cast"].nunique() == 1)
    grouped = (
        known.groupby(["date", "kod_zsj"], as_index=False)[
            ["POP_CELKEM", "parkovacich_mist_v_zps"]
        ]
        .sum(min_count=1)
    )
    grouped["naz_zsj"] = grouped["kod_zsj"].map(names).fillna(grouped["kod_zsj"])
    grouped["mestska_cast"] = grouped["kod_zsj"].map(districts)
    grouped = grouped[
        grouped["POP_CELKEM"].notna()
        & grouped["parkovacich_mist_v_zps"].notna()
        & (grouped["parkovacich_mist_v_zps"] > 0)
    ].copy()
    grouped["permits_per_space"] = (
        grouped["POP_CELKEM"] / grouped["parkovacich_mist_v_zps"]
    )
    return grouped


def _zsj_changes(zsj_months: pd.DataFrame) -> list[dict]:
    rows: list[dict] = []
    if zsj_months.empty:
        return rows
    for code, group in zsj_months.groupby("kod_zsj"):
        group = group.sort_values("date")
        positive = group[group["POP_CELKEM"] > 0]
        if len(positive) < 2:
            continue
        first = positive.iloc[0]
        latest = positive.iloc[-1]
        days = (latest["date"] - first["date"]).days
        if days <= 0:
            continue
        annual_change = (
            (float(latest["POP_CELKEM"]) - float(first["POP_CELKEM"]))
            / days
            * 365
        )
        rows.append(
            {
                "code": str(code),
                "name": latest["naz_zsj"],
                "district": latest["mestska_cast"] if pd.notna(latest["mestska_cast"]) else None,
                "date": latest["date"].date().isoformat(),
                "start_permits": round(float(first["POP_CELKEM"])),
                "end_permits": round(float(latest["POP_CELKEM"])),
                "annual_change": round(annual_change, 2),
                "pressure_change": round(
                    float(latest["permits_per_space"])
                    - float(first["permits_per_space"]),
                    3,
                ),
            }
        )
    return rows


def _zsj_pressure_series(zsj_months: pd.DataFrame, limit: int = 6, *, min_spaces: int = 50) -> list[dict]:
    if zsj_months.empty:
        return []
    latest_date = zsj_months["date"].max()
    leaders = (
        zsj_months[
            zsj_months["date"].eq(latest_date)
            & zsj_months["parkovacich_mist_v_zps"].ge(min_spaces)
        ]
        .sort_values(["permits_per_space", "kod_zsj"], ascending=[False, True])
        .head(limit)["kod_zsj"]
        .tolist()
    )
    selected = zsj_months[zsj_months["kod_zsj"].isin(leaders)].copy()
    return [
        {
            "date": row.date.date().isoformat(),
            "code": str(row.kod_zsj),
            "name": row.naz_zsj,
            "district": row.mestska_cast if pd.notna(row.mestska_cast) else None,
            "permits": round(float(row.POP_CELKEM)),
            "spaces": round(float(row.parkovacich_mist_v_zps)),
            "value": round(float(row.permits_per_space), 3),
        }
        for row in selected.sort_values(["naz_zsj", "date"]).itertuples(index=False)
    ]


def _district_pressure(base: pd.DataFrame) -> pd.DataFrame:
    if base.empty:
        return base
    grouped = (
        base.groupby(["date", "mestska_cast"], as_index=False)[
            ["POP_CELKEM", "parkovacich_mist_v_zps"]
        ]
        .sum(min_count=1)
        .sort_values("date")
    )
    grouped = grouped[
        grouped["POP_CELKEM"].notna()
        & grouped["parkovacich_mist_v_zps"].notna()
        & (grouped["parkovacich_mist_v_zps"] > 0)
    ].copy()
    grouped["value"] = grouped["POP_CELKEM"] / grouped["parkovacich_mist_v_zps"]
    return grouped


def _forecast(
    district_pressure: pd.DataFrame,
    settings: ForecastSettings,
) -> list[dict]:
    rows: list[dict] = []
    if district_pressure.empty:
        return rows
    for district, group in district_pressure.groupby("mestska_cast"):
        group = group.sort_values("date")
        for row in group.itertuples(index=False):
            rows.append(
                {
                    "district": str(district),
                    "date": row.date.date().isoformat(),
                    "kind": "Skutečnost",
                    "value": round(float(row.value), 3),
                }
            )
        window = group.tail(settings.history_months)
        if len(window) < 2:
            continue
        periods = window["date"].dt.to_period("M").astype("int64")
        origin_period = int(periods.iloc[0])
        x_values = periods.to_numpy() - origin_period
        slope, intercept = np.polyfit(x_values, window["value"].to_numpy(), 1)
        residuals = window["value"].to_numpy() - (slope * x_values + intercept)
        spread = float(residuals.std(ddof=1)) if len(residuals) > 1 else 0
        future_dates = pd.date_range(
            group["date"].max() + pd.offsets.MonthEnd(1),
            periods=settings.horizon_months,
            freq="ME",
        )
        for future_date in future_dates:
            future_index = future_date.to_period("M").ordinal - origin_period
            predicted = float(slope * future_index + intercept)
            rows.append(
                {
                    "district": str(district),
                    "date": future_date.date().isoformat(),
                    "kind": "Predikce",
                    "value": round(predicted, 3),
                    "lower": round(predicted - spread, 3),
                    "upper": round(predicted + spread, 3),
                }
            )
    return rows


def build_overview_analytics(
    df: pd.DataFrame,
    filters: ExplorerFilters,
    forecast_settings: ForecastSettings = ForecastSettings(),
) -> dict:
    invariant_scoped = _filter_rows(df, filters, apply_cast_dne=False)
    parker_scoped = _filter_rows(df, filters)
    invariant_columns = list(PERMIT_TYPES.values()) + [
        "POP_CELKEM",
        "parkovacich_mist_v_zps",
    ]
    base = _zone_month_values(
        canonical_zone_month_rows(invariant_scoped),
        invariant_columns,
    )
    parker_base = parker_counts(_zone_month_values(
        parker_scoped, [*PARKER_TYPES.values(), "carsharing", "ekologicka"]
    ))
    zsj_months = _zsj_months(base)
    district_pressure = _district_pressure(base)
    return {
        "zone_mix": _zone_mix(base),
        "parker_share_by_district": _parker_share_by_district(parker_base),
        "spaces_by_zone": _spaces_by_zone(base),
        "permits_by_type": _long_time_series(base, PERMIT_TYPES),
        "parkers_by_type": _long_time_series(parker_base, PARKER_TYPES),
        "zsj_changes": _zsj_changes(zsj_months),
        "zsj_pressure": _zsj_pressure_series(zsj_months),
        "zsj_pressure_alternatives": {
            str(minimum): _zsj_pressure_series(zsj_months, min_spaces=minimum)
            for minimum in (0, 100, 200)
        },
        "forecast": _forecast(district_pressure, forecast_settings),
    }


def _spaces_by_zone(base: pd.DataFrame) -> list[dict]:
    if base.empty:
        return []
    grouped = (
        base.groupby(["date", "typ_zony"], as_index=False)["parkovacich_mist_v_zps"]
        .sum()
        .sort_values("date")
    )
    return [
        {
            "date": row.date.date().isoformat(),
            "series": str(row.typ_zony),
            "value": round(float(row.parkovacich_mist_v_zps)),
        }
        for row in grouped.itertuples(index=False)
    ]


def map_metrics(df: pd.DataFrame, filters: ExplorerFilters) -> dict:
    """Compare neighbouring places in one month, independently of map clicks."""
    scoped = _filter_rows(df, filters, apply_cast_dne=False)
    if scoped.empty:
        return {"date": None, "localities": {}, "sections": {}}
    latest = scoped["date"].max()
    month = scoped[scoped["date"].eq(latest)]
    capacity = "parkovacich_mist_v_zps"
    base = canonical_zone_month_rows(month).set_index("kod_useku")
    base = base.loc[base[capacity].gt(0), ["kod_zsj", capacity, "POP_CELKEM"]].copy()

    observations = month[month["cast_dne"].isin(filters.cast_dne)] if filters.cast_dne else month
    # Average within each section before combining sections with different coverage.
    base["occupancy"] = observations.groupby("kod_useku")["obsazenost"].mean()
    base["occupied"] = base["occupancy"] * base[capacity]
    base["measured"] = base[capacity].where(base["occupancy"].notna())
    counts = observations[["kod_useku", "navstevnici_neplatici", "soucet_vsech_typu", "volna_mista"]].dropna()
    counts = counts.assign(parked=counts["soucet_vsech_typu"] - counts["volna_mista"])
    base = base.join(counts.groupby("kod_useku")[["navstevnici_neplatici", "parked"]].mean())

    def indicators(rows):
        values = pd.DataFrame({
            "pressure": rows["POP_CELKEM"] / rows[capacity],
            "occupancy": rows["occupied"] / rows["measured"],
            "unpaid": rows["navstevnici_neplatici"] / rows["parked"].where(rows["parked"] > 0),
        })
        return values.replace([np.inf, -np.inf, np.nan], None).to_dict("index")

    localities = base.groupby("kod_zsj").sum(numeric_only=True, min_count=1)
    return {"date": latest.date().isoformat(), "localities": indicators(localities), "sections": indicators(base)}
