"""Pandera validation of the records that came out of Kafka.

Invalid rows are not fixed here - they are moved to data/invalid_records.csv
together with the reason, and only valid rows go further.
"""
import json

import pandas as pd
import pandera.pandas as pa
from pandera.errors import SchemaErrors

from src import stats
from src.config import CONSUMED, INVALID_CSV, VALID_CSV

GRADES = ["research", "needs_id", "casual"]
ICONIC = ["Plantae", "Aves", "Insecta", "Mammalia", "Reptilia", "Amphibia",
          "Actinopterygii", "Mollusca", "Arachnida", "Fungi", "Chromista",
          "Protozoa", "Animalia"]
COUNTS = ["identifications_count", "num_agreements", "num_disagreements",
          "faves_count", "comments_count", "photos_count"]


def build_schema():
    today = pd.Timestamp.now().normalize()
    cols = {
        # 1. id must be a positive int and unique
        "obs_id": pa.Column(int, [pa.Check.gt(0)], unique=True,
                            report_duplicates="exclude_first"),
        # 2. dates: real, not in the future, not too old
        "observed_on": pa.Column(pa.DateTime, [
            pa.Check.ge(pd.Timestamp("2000-01-01")),
            pa.Check.le(today, error="observed_on is in the future"),
        ]),
        "created_at": pa.Column(pa.DateTime),
        # 3. allowed categories
        "quality_grade": pa.Column(str, pa.Check.isin(GRADES)),
        "iconic_taxon": pa.Column(str, pa.Check.isin(ICONIC), nullable=True),
        # 4. point must be inside the Kazakhstan bounding box
        "latitude": pa.Column(float, pa.Check.in_range(40.0, 56.0)),
        "longitude": pa.Column(float, pa.Check.in_range(46.0, 88.0)),
        # 5. no negative numbers
        "positional_accuracy": pa.Column(float, pa.Check.ge(0), nullable=True),
        "user_login": pa.Column(str),
    }
    for c in COUNTS:
        cols[c] = pa.Column(int, pa.Check.ge(0))

    # 6. custom: you can't upload a photo before you made it
    # (1 day of slack because observed_on is local date, created_at is utc)
    uploaded_after_seen = pa.Check(
        lambda d: d["created_at"] >= d["observed_on"] - pd.Timedelta(days=1),
        element_wise=False,
        error="created_at earlier than observed_on",
        name="uploaded_after_seen",
    )
    return pa.DataFrameSchema(cols, checks=[uploaded_after_seen], coerce=True)


def load_consumed():
    with open(CONSUMED, encoding="utf-8") as f:
        df = pd.DataFrame([json.loads(line) for line in f])
    # dates come as text; bad text -> NaT, schema will catch it
    df["observed_on"] = pd.to_datetime(df["observed_on"], errors="coerce")
    df["created_at"] = pd.to_datetime(df["created_at"], errors="coerce", utc=True).dt.tz_convert(None)
    return df


def validate(df=None):
    if df is None:
        df = load_consumed()
    schema = build_schema()
    reasons = {}
    try:
        out = schema.validate(df, lazy=True)
    except SchemaErrors as err:
        fc = err.failure_cases
        out = df
        for _, row in fc[fc["index"].notna()].iterrows():
            what = "row" if row["schema_context"] == "DataFrameSchema" else row["column"]
            msg = f"{what}: {row['check']}"
            lst = reasons.setdefault(int(row["index"]), [])
            if msg not in lst:  # dataframe checks repeat once per column
                lst.append(msg)

    bad_idx = sorted(reasons)
    invalid = df.loc[bad_idx].copy()
    invalid["errors"] = [" | ".join(reasons[i]) for i in bad_idx]

    valid = out.drop(index=bad_idx)
    # test rows never go to the final data, even if they passed
    leaked = valid["is_test"].sum()
    valid = valid[~valid["is_test"]].drop(columns=["is_test", "run_id"])

    invalid.to_csv(INVALID_CSV, index=False)
    valid.to_csv(VALID_CSV, index=False)

    n_test = int(df["is_test"].sum())
    caught = int(invalid["is_test"].sum())
    print(f"checked {len(df)} rows: valid {len(valid)}, invalid {len(invalid)}")
    print(f"test rows sent: {n_test}, caught by schema: {caught}, passed: {int(leaked)}")
    if len(invalid):
        print("\ninvalid rows:")
        print(invalid[["obs_id", "is_test", "errors"]].to_string(index=False))

    stats.put(valid=len(valid), invalid=len(invalid), invalid_test=caught,
              invalid_real=len(invalid) - caught)
    return valid, invalid


if __name__ == "__main__":
    validate()
