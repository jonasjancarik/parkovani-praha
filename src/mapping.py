import json
import os
import time
from pathlib import Path
from tempfile import TemporaryDirectory

import geopandas as gpd
import pandas as pd
import requests
from shapely.geometry import Point, Polygon

from .permit_zone_mapping import PRAGUE_METRIC_CRS, load_month_zones


def get_zones_polygons(district=None):
    zone_files = os.listdir("data/downloaded/parked_cars")
    if district:
        zone_files = [file for file in zone_files if file.startswith(district)]

    zone_polygons = []

    for i, file in enumerate(zone_files, start=1):
        print(f"Processing {i}/{len(zone_files)} ({file})", end="\r")
        try:
            zone_polygons_this_district = json_to_polygons(  # todo: this could definitely be more efficient, we don't have to convert to polys zones that we already have
                json.load(
                    open(
                        f"data/downloaded/parked_cars/{file}",
                        "r",
                        encoding="utf-8",
                    )
                )
            )
        except json.decoder.JSONDecodeError:  # sometimes the json is malformed
            continue

        # extract existing zone codes into a set
        existing_zone_codes = set([poly["CODE"] for poly in zone_polygons])

        for poly in zone_polygons_this_district:
            if poly["CODE"] not in existing_zone_codes:
                zone_polygons.append(poly)

    return zone_polygons


def json_to_polygons(json_data):
    """
    Convert TSK JSON data to Shapely polygons
    """

    def parse_coordinates(feature, building=False):
        if building and feature.get("geometry"):
            try:
                return Point(feature["geometry"]["coordinates"])
            except TypeError:
                return None

        try:
            return Polygon(feature["geometry"]["coordinates"][0])
        except TypeError:  # sometimes the coordinates are nested one level deeper
            try:
                return Polygon(feature["geometry"]["coordinates"][0][0])
            except TypeError:
                # sometimes the coordinates are empty (None)
                return None

    polygons = []
    for feature in json_data["features"]:
        if "KOD_ZSJ" in feature["properties"]:
            polygon_data = {
                "KOD_ZSJ": feature["properties"]["KOD_ZSJ"],
                "NAZ_ZSJ": feature["properties"]["NAZ_ZSJ"],
                "coordinates": parse_coordinates(feature),
            }
            if polygon_data["coordinates"]:
                polygons.append(polygon_data)
        elif "CODE" in feature["properties"]:
            if "-" in str(feature["properties"]["CODE"]):  # zone codes have a dash
                polygon_data = {
                    "CODE": feature["properties"]["CODE"],
                    "coordinates": parse_coordinates(feature),
                }
                if polygon_data["coordinates"]:
                    polygons.append(polygon_data)
            else:
                polygon_data = {
                    "CODE": feature["properties"]["CODE"],
                    "coordinates": parse_coordinates(feature, building=True),
                }
                if polygon_data["coordinates"]:
                    polygons.append(polygon_data)

    return polygons


def dominant_area(geometry, areas):
    """Return a unique largest positive overlap, never a nearest-area guess."""
    if geometry.is_empty or geometry.area <= 0:
        return None
    candidates = areas.iloc[areas.sindex.query(geometry, predicate="intersects")]
    overlaps = candidates.geometry.intersection(geometry).area
    winners = candidates[(overlaps > 0) & (overlaps == overlaps.max())]
    if len(winners) != 1:
        return None
    winner = winners.iloc[0]
    return str(winner.KOD), winner.NAZEV, min(1.0, overlaps.max() / geometry.area)


def extend_area_mapping(mapping, sections, archive, zones_dir):
    """Keep existing links and use the latest observed shape of each missing section."""
    areas = gpd.read_file(f"zip://{archive}!554782/ZSJ_P.shp", columns=["KOD", "NAZEV"])
    areas = areas.to_crs(PRAGUE_METRIC_CRS)
    areas.geometry = areas.geometry.make_valid()
    if areas.empty or areas.KOD.isna().any() or areas.KOD.duplicated().any():
        raise ValueError("Invalid Prague ZSJ layer")
    names = mapping.set_index("kod_zsj")["naz_zsj"].to_dict()
    additions = []
    for date, group in sections.groupby("date"):
        month = date[:7].replace("-", "")
        districts = group.set_index("kod_useku")["mestska_cast"].to_dict()
        zones = load_month_zones(zones_dir, month, set(districts)).to_crs(PRAGUE_METRIC_CRS)
        for zone in zones.itertuples():
            match = dominant_area(zone.geometry, areas)
            if match is None:
                print(f"No unique ZSJ overlap for {zone.usek_code}")
                continue
            code, name, share = match
            additions.append({
                "kod_zsj": code, "naz_zsj": names.get(code, name),
                "code": zone.usek_code, "overlap": share,
                "mestska_cast": districts[zone.usek_code],
            })
    return pd.concat([mapping, pd.DataFrame(additions)], ignore_index=True).sort_values("code")


def map_zones_to_areas(archive=None):
    """Extend the checked-in mapping from the processed section inventory."""
    path = Path("data/useky_zsj_mapping.csv")
    mapping = pd.read_csv(path, dtype=str).drop_duplicates()
    if mapping.code.duplicated().any():
        raise ValueError("Conflicting ZSJ assignments for the same section")
    sections = pd.read_csv(
        "data/processed/data_parking.csv", dtype=str,
        usecols=["kod_useku", "date", "mestska_cast"],
    )
    missing = sections.loc[~sections.kod_useku.isin(mapping.code)]
    if missing.empty:
        print("All sections already have a ZSJ.")
        return
    latest = missing.sort_values("date").drop_duplicates("kod_useku", keep="last")
    with TemporaryDirectory() as tmp:
        if archive is None:
            response = requests.get(
                "https://services.cuzk.gov.cz/shp/obec/epsg-5514/554782.zip", timeout=120
            )
            response.raise_for_status()
            archive = Path(tmp) / "554782.zip"
            archive.write_bytes(response.content)
        result = extend_area_mapping(
            mapping, latest, Path(archive).resolve(), Path("data/downloaded/parked_cars")
        )
    print(f"Added {len(result) - len(mapping)} of {len(latest)} missing sections")
    if len(result) > len(mapping):
        result.to_csv(path, index=False)


def map_buildings_to_zones():
    # start timer
    start_time = time.time()

    # get buildings coordinates from the latest file
    print("Loading buildings...")

    building_files = sorted(os.listdir("data/downloaded/buildings"))

    known_buildings = set()

    buildings_points = []

    for i, building_file in enumerate(building_files, start=1):
        print(f"Processing {i}/{len(building_files)} ({building_file})", end="\r")
        buildings_points_current = json_to_polygons(
            json.load(
                open(
                    f"data/downloaded/buildings/{building_file}",
                    "r",
                    encoding="utf-8",
                )
            )
        )

        for building in buildings_points_current:  # todo: more efficient way to do this - exclude buildings before converting to polygons
            if building["CODE"] not in known_buildings:
                buildings_points.append(building)
                known_buildings.add(building["CODE"])
            # else:
            #     # get building_point from buildings_points
            #     building_point = next(  # super slow
            #         point for point in buildings_points if point["CODE"] == building["CODE"]
            #     )
            #     if not equals(building_point["coordinates"], building["coordinates"]):  # this happens quite often for some reason
            #         print(
            #             f"Building {building['CODE']} has multiple coordinates - using the first one"
            #         )
            #         buildings_points.append(building)

    print("Mapping buildings to zones...")

    useky_polygons = get_zones_polygons()

    print(f"Loaded {len(useky_polygons)} zones           ")

    # Convert data into GeoDataFrames
    buildings_gdf = gpd.GeoDataFrame(buildings_points, geometry="coordinates")
    useky_gdf = gpd.GeoDataFrame(useky_polygons, geometry="coordinates")

    # Spatial join on the nearest úsek
    joined_gdf = gpd.sjoin_nearest(
        buildings_gdf, useky_gdf, how="left", distance_col="distance"
    )

    # Extract the columns we need
    final_gdf = joined_gdf[["CODE_left", "CODE_right"]]

    # Rename the columns
    final_gdf = final_gdf.rename(
        columns={"CODE_left": "building_code", "CODE_right": "usek_code"}
    )

    # sort by building_code
    final_gdf = final_gdf.sort_values(by="building_code")

    # Save the result to a CSV file
    final_gdf.to_csv("data/buildings_useky_mapping.csv", index=False)

    # end timer
    print(f"Done in {time.time() - start_time:.2f} seconds.")
