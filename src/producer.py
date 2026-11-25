"""Kafka producer: sends every collected record to the topic as JSON.

Each message gets the run id, so a consumer of one run ignores old runs
left in the topic. After the data, an end-of-stream marker is sent to
every partition - this is how the consumer knows when to stop.
"""
import argparse
import json

import pandas as pd
from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from src import stats
from src.config import BOOTSTRAP, PARTITIONS, RAW_CSV, TOPIC


def ensure_topic():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    meta = admin.list_topics(timeout=10)
    if TOPIC in meta.topics:
        n = len(meta.topics[TOPIC].partitions)
        print(f"topic '{TOPIC}' already exists ({n} partitions)")
        return n
    t = NewTopic(TOPIC, num_partitions=PARTITIONS, replication_factor=1,
                 config={"retention.ms": str(7 * 24 * 3600 * 1000)})
    for _, fut in admin.create_topics([t]).items():
        fut.result()
    print(f"created topic '{TOPIC}' with {PARTITIONS} partitions")
    return PARTITIONS


def test_records(base):
    # deliberately broken rows for the pandera demo, all marked is_test
    bad = []
    fixes = [
        {"latitude": 0.0, "longitude": 0.0},                       # not in Kazakhstan
        {"quality_grade": "super_rare"},                           # unknown category
        {"observed_on": "2031-06-01"},                             # date in the future
        {"positional_accuracy": -50, "identifications_count": -1},  # negative numbers
        {"observed_on": "2025-05-10", "created_at": "2024-01-01T10:00:00+05:00"},  # uploaded before seen
    ]
    for i, fix in enumerate(fixes, 1):
        r = dict(base)
        r.update(fix)
        r["obs_id"] = 990000000 + i
        bad.append(r)
    dup = dict(base)  # same obs_id as a real record
    bad.append(dup)
    for r in bad:
        r["is_test"] = True
    return bad


def run(run_id, with_tests=True):
    parts = ensure_topic()
    df = pd.read_csv(RAW_CSV)
    recs = df.astype(object).where(df.notna(), None).to_dict("records")
    for r in recs:
        r["is_test"] = False
    if with_tests:
        recs += test_records(recs[0])

    p = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all", "linger.ms": 20})
    ok, failed = 0, 0

    def on_delivery(err, msg):
        nonlocal ok, failed
        if err:
            failed += 1
            print(f"delivery failed: {err}")
        else:
            ok += 1

    for r in recs:
        r["run_id"] = run_id
        try:
            p.produce(TOPIC, key=str(r["obs_id"]), value=json.dumps(r, default=str),
                      on_delivery=on_delivery)
        except (BufferError, KafkaException) as e:
            failed += 1
            print(f"could not queue {r['obs_id']}: {e}")
        p.poll(0)
    p.flush(30)

    data_ok = ok
    print(f"published {data_ok} messages, failed {failed} (run {run_id})")
    stats.put(run_id=run_id, published=data_ok, publish_failed=failed,
              test_records_sent=len(recs) - len(df))

    for part in range(parts):
        eos = {"_eos": True, "run_id": run_id, "sent": data_ok}
        p.produce(TOPIC, value=json.dumps(eos), partition=part)
    p.flush(30)
    return data_ok


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", default="manual")
    ap.add_argument("--no-tests", action="store_true", help="do not send broken test rows")
    a = ap.parse_args()
    run(a.run_id, not a.no_tests)
