"""Collect iNaturalist observations made in Kazakhstan.

One request per month of the chosen year, so every season gets the same
number of records. Raw (flattened) rows go to data/raw_data.csv and are
never changed after that.
"""
import time

import pandas as pd
import requests

from src import stats
from src.config import API_URL, MONTH_TOTALS, PER_MONTH, PLACE_ID, RAW_CSV, YEAR

HEADERS = {"User-Agent": "kbtu-sis2-student-project (data collection course)"}


def get_page(params, tries=4):
    for i in range(tries):
        try:
            r = requests.get(API_URL, params=params, headers=HEADERS, timeout=30)
        except requests.RequestException as e:
            print(f"  request failed: {e}")
        else:
            if r.status_code == 200:
                return r.json()
            print(f"  bad status {r.status_code}: {r.text[:120]}")
        time.sleep(2 ** i * 2)  # 2, 4, 8, 16 sec
    return None


def flatten(o):
    taxon = o.get("taxon") or {}
    user = o.get("user") or {}
    lat = lon = None
    if o.get("location"):
        lat, lon = (float(x) for x in o["location"].split(","))
    return {
        "obs_id": o["id"],
        "observed_on": o.get("observed_on"),
        "time_observed_at": o.get("time_observed_at"),
        "created_at": o.get("created_at"),
        "quality_grade": o.get("quality_grade"),
        "iconic_taxon": taxon.get("iconic_taxon_name"),
        "taxon_id": taxon.get("id"),
        "taxon_name": taxon.get("name"),
        "taxon_rank": taxon.get("rank"),
        "common_name": taxon.get("preferred_common_name"),
        "threatened": taxon.get("threatened"),
        "introduced": taxon.get("introduced"),
        "latitude": lat,
        "longitude": lon,
        "positional_accuracy": o.get("positional_accuracy"),
        "obscured": o.get("obscured"),
        "place_guess": o.get("place_guess"),
        "user_login": user.get("login"),
        "user_obs_count": user.get("observations_count"),
        "identifications_count": o.get("identifications_count"),
        "num_agreements": o.get("num_identification_agreements"),
        "num_disagreements": o.get("num_identification_disagreements"),
        "faves_count": o.get("faves_count"),
        "comments_count": o.get("comments_count"),
        "photos_count": len(o.get("photos") or []),
        "captive": o.get("captive"),
        "license_code": o.get("license_code"),
    }


def collect():
    rows, totals = [], []
    for m in range(1, 13):
        params = {
            "place_id": PLACE_ID,
            "year": YEAR,
            "month": m,
            "per_page": PER_MONTH,
            "order_by": "id",
            "order": "asc",
        }
        data = get_page(params)
        if data is None:
            print(f"month {m:02d}: skipped after retries")
            continue
        got = [flatten(o) for o in data["results"]]
        rows += got
        totals.append({"year": YEAR, "month": m, "total_results": data["total_results"]})
        print(f"month {m:02d}: got {len(got)} (all in API: {data['total_results']})")
        time.sleep(1.2)  # inat asks for max ~60 req/min

    df = pd.DataFrame(rows)
    RAW_CSV.parent.mkdir(exist_ok=True)
    df.to_csv(RAW_CSV, index=False)
    pd.DataFrame(totals).to_csv(MONTH_TOTALS, index=False)
    stats.put(collected=len(df))
    print(f"saved {len(df)} records -> {RAW_CSV.name}")
    return df


if __name__ == "__main__":
    collect()
