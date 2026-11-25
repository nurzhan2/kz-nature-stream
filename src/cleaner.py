"""Cleaning and transformation with pandas + NumPy (only valid rows come here)."""
import re

import numpy as np
import pandas as pd

from src import stats
from src.config import CLEAN_CSV, DATA, VALID_CSV

ALMATY = (43.2389, 76.8897)
BOOL_COLS = ["threatened", "introduced", "obscured", "captive"]
INT_COLS = ["obs_id", "taxon_id", "user_obs_count", "identifications_count",
            "num_agreements", "num_disagreements", "faves_count",
            "comments_count", "photos_count"]


def missing_report(df):
    miss = df.isna().sum()
    rep = pd.DataFrame({"missing": miss, "pct": (miss / len(df) * 100).round(1)})
    return rep[rep["missing"] > 0].sort_values("missing", ascending=False)


def fix_types(df):
    df["observed_on"] = pd.to_datetime(df["observed_on"])
    df["created_at"] = pd.to_datetime(df["created_at"])
    df["time_observed_at"] = pd.to_datetime(df["time_observed_at"], errors="coerce", utc=True)
    for c in BOOL_COLS:
        df[c] = df[c].map({True: True, False: False, "True": True, "False": False}).astype("boolean")
    for c in INT_COLS:
        df[c] = pd.to_numeric(df[c], errors="coerce").astype("Int64")
    for c in ["quality_grade", "iconic_taxon", "taxon_rank", "license_code"]:
        df[c] = df[c].astype("category")
    return df


def fill_missing(df):
    df["iconic_taxon"] = df["iconic_taxon"].cat.add_categories("Unknown").fillna("Unknown")
    df["taxon_rank"] = df["taxon_rank"].cat.add_categories("none").fillna("none")
    df["taxon_name"] = df["taxon_name"].fillna("unidentified")
    df["common_name"] = df["common_name"].fillna(df["taxon_name"])
    df["place_guess"] = df["place_guess"].fillna("unknown")
    df["license_code"] = df["license_code"].cat.add_categories("all-rights-reserved").fillna("all-rights-reserved")
    # booleans from taxon are empty when there is no taxon -> treat as False
    for c in BOOL_COLS:
        df[c] = df[c].fillna(False)
    # positional_accuracy stays NaN on purpose (unknown != 0 m), we keep a flag
    df["has_accuracy"] = df["positional_accuracy"].notna()
    return df


COUNTRY = {"kz", "kazakhstan", "казахстан", "қазақстан", "unknown"}
# place names come in english, russian and kazakh - bring the big ones to one spelling
CITY = {"алматы": "almaty", "астана": "astana", "нур-султан": "astana", "целиноград": "tselinograd",
        "караганда": "karaganda", "қарағанды": "karaganda", "шымкент": "shymkent",
        "актау": "aktau", "aqtau": "aktau", "актобе": "aktobe", "aqtobe": "aktobe",
        "кызылорда": "kyzylorda", "костанай": "kostanay", "павлодар": "pavlodar",
        "усть-каменогорск": "oskemen", "өскемен": "oskemen", "конаев": "konaev",
        "тараз": "taraz", "семей": "semey", "атырау": "atyrau", "уральск": "oral"}


def city_of(place):
    parts = []
    for p in place.split(","):
        p = re.sub(r"\b\d{6}\b|\b[23456789CFGHJMPQRVWX]{4,8}\+[23456789CFGHJMPQRVWX]*", "", p)  # postal + plus codes
        p = p.strip().lower()
        if p and p not in COUNTRY and not re.fullmatch(r"kz-[a-z]+|\d+", p):
            parts.append(p)
    if not parts:
        return "unknown"
    return CITY.get(parts[-1], parts[-1])


def normalize_text(df):
    df["user_login"] = df["user_login"].str.strip().str.lower()
    df["common_name"] = df["common_name"].str.strip().str.title()
    df["place_guess"] = (df["place_guess"].str.strip()
                         .str.replace(r"\s+", " ", regex=True)
                         .replace("", "unknown"))
    df["region"] = df["place_guess"].map(city_of)
    return df


def numpy_features(df):
    lat = np.radians(df["latitude"].to_numpy(float))
    lon = np.radians(df["longitude"].to_numpy(float))
    alat, alon = np.radians(ALMATY)
    a = np.sin((lat - alat) / 2) ** 2 + np.cos(lat) * np.cos(alat) * np.sin((lon - alon) / 2) ** 2
    df["dist_almaty_km"] = np.round(6371 * 2 * np.arcsin(np.sqrt(a)), 1)

    ids = df["identifications_count"].to_numpy(float)
    agr = df["num_agreements"].to_numpy(float)
    df["agreement_ratio"] = np.round(np.divide(agr, ids, out=np.zeros_like(ids), where=ids > 0), 3)

    df["log_user_obs"] = np.round(np.log1p(df["user_obs_count"].to_numpy(float)), 3)
    df["upload_delay_days"] = (df["created_at"] - df["observed_on"]).dt.days.clip(lower=0)
    df["month"] = df["observed_on"].dt.month
    df["season"] = np.select(
        [df["month"].isin([12, 1, 2]), df["month"].isin([3, 4, 5]), df["month"].isin([6, 7, 8])],
        ["winter", "spring", "summer"], default="autumn")
    return df


def clean(df=None):
    if df is None:
        df = pd.read_csv(VALID_CSV)
    n0 = len(df)
    print(f"input: {n0} valid rows")
    print("\nmissing values before:")
    print(missing_report(df).to_string())

    df = fix_types(df)
    df = fill_missing(df)

    dup_id = df.duplicated("obs_id").sum()
    df = df.drop_duplicates("obs_id")
    # same person, same species, same day, same spot = one sighting uploaded twice
    key = ["user_login", "taxon_name", "observed_on", "latitude", "longitude"]
    dup_content = df.duplicated(key).sum()
    df = df.drop_duplicates(key)
    print(f"\nduplicates removed: by id {dup_id}, same sighting twice {dup_content}")

    df = normalize_text(df)
    df = numpy_features(df)

    # drop zoo/garden animals and plants, and points with huge error (> 50 km)
    before = len(df)
    df = df[(~df["captive"]) & ((df["positional_accuracy"] <= 50_000) | df["positional_accuracy"].isna())]
    print(f"filter (wild + accuracy <= 50 km): {before} -> {len(df)}")

    df = df.sort_values("obs_id").reset_index(drop=True)
    df.to_csv(CLEAN_CSV, index=False)

    by_group = (df.groupby("iconic_taxon", observed=True)
                  .agg(obs=("obs_id", "count"),
                       species=("taxon_name", "nunique"),
                       research_share=("quality_grade", lambda s: round((s == "research").mean(), 3)),
                       avg_ids=("identifications_count", "mean"),
                       median_dist_km=("dist_almaty_km", "median"))
                  .sort_values("obs", ascending=False))
    print("\ngroupby iconic_taxon:")
    print(by_group.round(2).to_string())
    by_group.to_csv(DATA / "group_summary.csv")

    pivot = df.pivot_table(index="month", columns="iconic_taxon", values="obs_id",
                           aggfunc="count", fill_value=0, observed=True)
    pivot.to_csv(DATA / "month_by_group_pivot.csv")
    long = pivot.reset_index().melt(id_vars="month", var_name="iconic_taxon", value_name="obs")
    print(f"\npivot month x group: {pivot.shape}, melted back to long: {long.shape}")

    stats.put(after_cleaning=len(df), dup_removed=int(dup_id + dup_content),
              filtered_out=int(before - len(df)))
    return df


if __name__ == "__main__":
    clean()
