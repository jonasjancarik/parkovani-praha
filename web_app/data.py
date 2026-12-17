import json
from typing import Optional, Sequence

import numpy as np
import pandas as pd

from config import LAST_DOWNLOAD_PATH, PARKING_PATH


def load_parking_data() -> pd.DataFrame:
    df = pd.read_csv(PARKING_PATH, dtype={"kod_zsj": "string"})
    df["kod_zsj"] = df["kod_zsj"].str.replace(r"^(\d+)\.0+$", r"\1", regex=True)
    df["date"] = pd.to_datetime(df["date"])
    df["year"] = df["date"].dt.year
    df["month"] = df["date"].dt.month
    return df


def last_download_date() -> Optional[str]:
    """Day of the last export from the TSK portal, or None when it is not recorded."""
    try:
        return json.loads(LAST_DOWNLOAD_PATH.read_text(encoding="utf-8"))["date"]
    except (OSError, ValueError, KeyError, TypeError):
        return None


def zone_rows_for_cast_dne(
    df: pd.DataFrame,
    zone_codes: Sequence[str],
    cast_dne: Optional[str],
) -> pd.DataFrame:
    scoped = df[df["kod_useku"].isin(zone_codes)].copy()
    if scoped.empty:
        return scoped

    if cast_dne:
        scoped["_cast_rank"] = (scoped["cast_dne"] != cast_dne).astype(int)
        sort_cols = ["kod_useku", "date", "_cast_rank", "cast_dne"]
    else:
        sort_cols = ["kod_useku", "date", "cast_dne"]

    scoped = scoped.sort_values(sort_cols).drop_duplicates(
        subset=["kod_useku", "date"],
        keep="first",
    )
    return scoped.drop(columns="_cast_rank", errors="ignore")


def zone_filled_history(
    df: pd.DataFrame,
    zone_codes: Sequence[str],
    cast_dne: Optional[str],
    value_col: str = "parkovacich_mist_v_zps",
    gap_rel_tolerance: float = 0.10,
    gap_abs_tolerance: float = 3.0,
) -> pd.DataFrame:
    """Monthly history per zone with short gaps filled where capacity stayed the same."""
    scoped = zone_rows_for_cast_dne(df, zone_codes, cast_dne)
    if scoped.empty:
        return scoped

    filled_groups = []
    month_end = pd.offsets.MonthEnd()
    meta_cols = [col for col in scoped.columns if col not in {"date", value_col}]

    for zone_code, group in scoped.groupby("kod_useku"):
        group = (
            group.sort_values("date")
            .drop_duplicates(subset=["date"], keep="last")
            .set_index("date")
        )
        full_index = pd.date_range(group.index.min(), group.index.max(), freq=month_end)
        group = group.reindex(full_index)
        group.index.name = "date"
        group["kod_useku"] = zone_code

        for col in meta_cols:
            if col == "kod_useku":
                continue
            group[col] = group[col].ffill().bfill()

        prev_vals = group[value_col].ffill()
        next_vals = group[value_col].bfill()
        tolerance = np.maximum(
            gap_abs_tolerance,
            np.maximum(prev_vals.abs(), next_vals.abs()) * gap_rel_tolerance,
        )
        gap_fill_mask = (
            group[value_col].isna()
            & prev_vals.notna()
            & next_vals.notna()
            & ((prev_vals - next_vals).abs() <= tolerance)
        )
        if gap_fill_mask.any():
            group.loc[gap_fill_mask, value_col] = (
                (prev_vals + next_vals) / 2
            ).round()[gap_fill_mask]

        group = group[group[value_col].notna()].reset_index()
        filled_groups.append(group)

    return pd.concat(filled_groups, ignore_index=True)


def clip_to_common_period(filled: pd.DataFrame) -> pd.DataFrame:
    """Keep only the months for which every zone in the frame has data."""
    if filled.empty:
        return filled
    coverage = filled.groupby("kod_useku")["date"].agg(["min", "max"])
    if coverage.empty:
        return filled

    common_start = coverage["min"].max()
    common_end = coverage["max"].min()
    if common_start <= common_end:
        filled = filled[
            (filled["date"] >= common_start) & (filled["date"] <= common_end)
        ].copy()

    return filled


def zone_capacity_history(
    df: pd.DataFrame,
    zone_codes: Sequence[str],
    cast_dne: Optional[str],
    value_col: str = "parkovacich_mist_v_zps",
    gap_rel_tolerance: float = 0.10,
    gap_abs_tolerance: float = 3.0,
) -> pd.DataFrame:
    return clip_to_common_period(
        zone_filled_history(
            df,
            zone_codes,
            cast_dne,
            value_col=value_col,
            gap_rel_tolerance=gap_rel_tolerance,
            gap_abs_tolerance=gap_abs_tolerance,
        )
    )


def radius_spaces_series(
    df: pd.DataFrame,
    zone_codes: Sequence[str],
    cast_dne: Optional[str],
) -> pd.DataFrame:
    scoped = zone_capacity_history(df, zone_codes, cast_dne)
    if scoped.empty:
        return scoped

    return (
        scoped.groupby("date")[["parkovacich_mist_v_zps"]]
        .sum()
        .reset_index()
        .sort_values("date")
    )


def radius_latest_snapshot(
    df: pd.DataFrame,
    zone_codes: Sequence[str],
    cast_dne: Optional[str],
) -> pd.DataFrame:
    scoped = zone_rows_for_cast_dne(df, zone_codes, cast_dne)
    if scoped.empty:
        return scoped

    wanted_cols = [
        "kod_useku",
        "kod_zsj",
        "naz_zsj",
        "mestska_cast",
        "typ_zony",
        "date",
        "POP_CELKEM",
        "parkovacich_mist_v_zps",
        "obsazenost",
        "respektovanost",
    ]
    cols = [col for col in wanted_cols if col in scoped.columns]
    return (
        scoped.sort_values(["kod_useku", "date"])
        .drop_duplicates(subset=["kod_useku"], keep="last")
        .loc[:, cols]
        .copy()
    )
