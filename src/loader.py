"""Store cleaned data in SQLite (data/output.db).

INSERT OR IGNORE + primary keys make loading idempotent:
running it again with the same data adds nothing.
"""
import sqlite3
from datetime import datetime

import pandas as pd

from src import stats
from src.config import CLEAN_CSV, DB_PATH

SCHEMA = """
CREATE TABLE IF NOT EXISTS taxa (
    taxon_id     INTEGER PRIMARY KEY,
    name         TEXT NOT NULL,
    rank         TEXT,
    common_name  TEXT,
    iconic_taxon TEXT,
    threatened   INTEGER,
    introduced   INTEGER
);
CREATE TABLE IF NOT EXISTS observations (
    obs_id              INTEGER PRIMARY KEY,
    taxon_id            INTEGER REFERENCES taxa(taxon_id),
    observed_on         TEXT NOT NULL,
    created_at          TEXT NOT NULL,
    month               INTEGER,
    season              TEXT,
    quality_grade       TEXT NOT NULL,
    iconic_taxon        TEXT NOT NULL,
    latitude            REAL NOT NULL,
    longitude           REAL NOT NULL,
    positional_accuracy REAL,
    dist_almaty_km      REAL,
    place_guess         TEXT,
    region              TEXT,
    user_login          TEXT NOT NULL,
    identifications_count INTEGER,
    num_agreements      INTEGER,
    agreement_ratio     REAL,
    faves_count         INTEGER,
    comments_count      INTEGER,
    photos_count        INTEGER,
    upload_delay_days   INTEGER
);
CREATE TABLE IF NOT EXISTS load_log (
    run_at      TEXT,
    processed   INTEGER,
    inserted    INTEGER,
    total_after INTEGER
);
"""

OBS_COLS = ["obs_id", "taxon_id", "observed_on", "created_at", "month", "season",
            "quality_grade", "iconic_taxon", "latitude", "longitude",
            "positional_accuracy", "dist_almaty_km", "place_guess", "region",
            "user_login", "identifications_count", "num_agreements",
            "agreement_ratio", "faves_count", "comments_count", "photos_count",
            "upload_delay_days"]


def rows(df, cols):
    out = df[cols].astype(object).where(df[cols].notna(), None)
    return [tuple(r) for r in out.itertuples(index=False)]


def load(df=None):
    if df is None:
        df = pd.read_csv(CLEAN_CSV)
    df = df.copy()
    df["observed_on"] = pd.to_datetime(df["observed_on"]).dt.strftime("%Y-%m-%d")
    df["created_at"] = pd.to_datetime(df["created_at"]).dt.strftime("%Y-%m-%d %H:%M:%S")

    taxa = (df[df["taxon_id"].notna()]
            .drop_duplicates("taxon_id")
            .rename(columns={"taxon_name": "name", "taxon_rank": "rank"}))
    taxa["threatened"] = taxa["threatened"].astype(int)
    taxa["introduced"] = taxa["introduced"].astype(int)
    tcols = ["taxon_id", "name", "rank", "common_name", "iconic_taxon", "threatened", "introduced"]

    con = sqlite3.connect(DB_PATH)
    con.executescript(SCHEMA)
    before = con.execute("SELECT COUNT(*) FROM observations").fetchone()[0]
    with con:
        con.executemany(f"INSERT OR IGNORE INTO taxa VALUES ({','.join('?' * len(tcols))})",
                        rows(taxa, tcols))
        con.executemany(
            f"INSERT OR IGNORE INTO observations ({','.join(OBS_COLS)}) "
            f"VALUES ({','.join('?' * len(OBS_COLS))})",
            rows(df, OBS_COLS))
        after = con.execute("SELECT COUNT(*) FROM observations").fetchone()[0]
        con.execute("INSERT INTO load_log VALUES (?,?,?,?)",
                    (datetime.now().isoformat(timespec="seconds"), len(df), after - before, after))
    con.close()
    print(f"processed {len(df)}, inserted {after - before}, rows in db now {after}")
    return after - before, after


QUERIES = {
    "rows in observations": "SELECT COUNT(*) FROM observations",
    "distinct obs_id": "SELECT COUNT(DISTINCT obs_id) FROM observations",
    "duplicated obs_id": "SELECT COUNT(*) FROM (SELECT obs_id FROM observations GROUP BY obs_id HAVING COUNT(*) > 1)",
    "rows in taxa": "SELECT COUNT(*) FROM taxa",
    "obs without taxon": "SELECT COUNT(*) FROM observations WHERE taxon_id IS NULL",
    "points outside KZ box": "SELECT COUNT(*) FROM observations WHERE latitude NOT BETWEEN 40 AND 56 OR longitude NOT BETWEEN 46 AND 88",
}

TOP = """
SELECT o.iconic_taxon, COUNT(*) AS obs, ROUND(AVG(o.quality_grade = 'research'), 2) AS research_share
FROM observations o GROUP BY o.iconic_taxon ORDER BY obs DESC LIMIT 6
"""
THREATENED = """
SELECT t.name, t.common_name, COUNT(*) AS obs
FROM observations o JOIN taxa t ON t.taxon_id = o.taxon_id
WHERE t.threatened = 1 GROUP BY t.taxon_id ORDER BY obs DESC LIMIT 10
"""


def verify():
    con = sqlite3.connect(DB_PATH)
    res = {}
    for name, q in QUERIES.items():
        res[name] = con.execute(q).fetchone()[0]
        print(f"{name:25s} {res[name]}")
    print("\ntop groups:")
    print(pd.read_sql(TOP, con).to_string(index=False))
    print("\nthreatened species in the data:")
    print(pd.read_sql(THREATENED, con).to_string(index=False))
    print("\nload log:")
    print(pd.read_sql("SELECT * FROM load_log", con).to_string(index=False))
    con.close()
    return res


if __name__ == "__main__":
    load()
    load()  # second time on purpose - should insert 0
    verify()
