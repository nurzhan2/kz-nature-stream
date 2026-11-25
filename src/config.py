import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"
FIGS = ROOT / "figures"

# everything can be changed with env vars, see .env.example
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "kz-inat-observations")
PARTITIONS = int(os.getenv("KAFKA_PARTITIONS", "3"))

API_URL = "https://api.inaturalist.org/v1/observations"
PLACE_ID = int(os.getenv("INAT_PLACE_ID", "7342"))  # 7342 = Kazakhstan on iNaturalist
YEAR = int(os.getenv("INAT_YEAR", "2025"))
PER_MONTH = int(os.getenv("INAT_PER_MONTH", "100"))

RAW_CSV = DATA / "raw_data.csv"
MONTH_TOTALS = DATA / "month_totals.csv"
CONSUMED = DATA / "consumed.jsonl"
VALID_CSV = DATA / "validated.csv"
INVALID_CSV = DATA / "invalid_records.csv"
CLEAN_CSV = DATA / "processed.csv"
DB_PATH = DATA / "output.db"
STATS = DATA / "pipeline_stats.json"
