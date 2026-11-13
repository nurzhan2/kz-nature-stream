"""Runs the whole pipeline in order:
collect -> kafka (producer + consumer) -> pandera -> clean -> sqlite (x2) -> eda -> counts

python main.py                 # everything
python main.py --skip-collect  # reuse data/raw_data.csv, no API calls
"""
import argparse
import subprocess
import sys
import time
from datetime import datetime

import pandas as pd

from src import analysis, api_client, cleaner, loader, stats, validator
from src.config import DATA, RAW_CSV, STATS


class Tee:
    def __init__(self, *files):
        self.files = files

    def write(self, s):
        for f in self.files:
            f.write(s)
            f.flush()

    def flush(self):
        for f in self.files:
            f.flush()


def step(title):
    print(f"\n{'=' * 60}\n{title}\n{'=' * 60}")


def kafka_stage(run_id):
    log = open(DATA / "consumer_log.txt", "w", encoding="utf-8")
    cons = subprocess.Popen([sys.executable, "-u", "-m", "src.consumer", "--run-id", run_id],
                            stdout=log, stderr=subprocess.STDOUT)
    time.sleep(3)  # let the consumer join the group first
    prod = subprocess.run([sys.executable, "-u", "-m", "src.producer", "--run-id", run_id],
                          capture_output=True, text=True)
    print("[producer]")
    print(prod.stdout + prod.stderr)
    if prod.returncode != 0:
        cons.kill()
        sys.exit("producer failed - is kafka running? (docker compose up -d)")
    cons.wait(timeout=180)
    log.close()
    print("[consumer]")
    print((DATA / "consumer_log.txt").read_text(encoding="utf-8"))


def summary():
    s = stats.load()
    rows = [
        ("collected from API", s.get("collected")),
        ("test records added", s.get("test_records_sent")),
        ("published to Kafka", s.get("published")),
        ("consumed from Kafka", s.get("consumed")),
        ("valid (pandera)", s.get("valid")),
        ("invalid (pandera)", s.get("invalid")),
        ("  - of them test rows", s.get("invalid_test")),
        ("  - of them real rows", s.get("invalid_real")),
        ("after cleaning", s.get("after_cleaning")),
        ("inserted on 1st load", s.get("insert_1")),
        ("inserted on 2nd load", s.get("insert_2")),
        ("rows in SQLite", s.get("db_rows")),
    ]
    print(pd.DataFrame(rows, columns=["stage", "count"]).to_string(index=False))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--skip-collect", action="store_true")
    a = ap.parse_args()

    sys.__stdout__.reconfigure(errors="replace")  # windows console + cyrillic place names
    DATA.mkdir(exist_ok=True)
    logf = open(DATA / "pipeline_log.txt", "w", encoding="utf-8")
    sys.stdout = Tee(sys.__stdout__, logf)

    run_id = datetime.now().strftime("%Y%m%d-%H%M%S")
    print(f"pipeline run {run_id}")
    STATS.unlink(missing_ok=True)

    step("1. collect from iNaturalist API")
    if a.skip_collect and RAW_CSV.exists():
        n = len(pd.read_csv(RAW_CSV))
        stats.put(collected=n)
        print(f"using existing {RAW_CSV.name}: {n} rows")
    else:
        api_client.collect()

    step("2. kafka: producer -> topic -> consumer")
    kafka_stage(run_id)

    step("3. pandera validation")
    validator.validate()

    step("4. cleaning and transformation")
    cleaner.clean()

    step("5. sqlite load (two times to check idempotency)")
    ins1, _ = loader.load()
    ins2, total = loader.load()
    stats.put(insert_1=ins1, insert_2=ins2, db_rows=total)
    loader.verify()

    step("6. EDA")
    analysis.run()

    step("7. counts through the pipeline")
    summary()
    sys.stdout = sys.__stdout__
    logf.close()


if __name__ == "__main__":
    main()
