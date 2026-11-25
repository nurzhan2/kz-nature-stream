"""Kafka consumer: reads the messages of one run and saves them to data/consumed.jsonl.

Stops when an end-of-stream marker came from every partition
(or after IDLE_LIMIT seconds without messages, just in case).
"""
import argparse
import json
import time

from confluent_kafka import Consumer, KafkaError

from src import stats
from src.config import BOOTSTRAP, CONSUMED, TOPIC

IDLE_LIMIT = 60


def run(run_id):
    c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": f"sis2-{run_id}",
        "auto.offset.reset": "earliest",
    })
    c.subscribe([TOPIC])

    # wait for the topic to show up (consumer may start before producer)
    parts = 0
    for _ in range(30):
        md = c.list_topics(TOPIC, timeout=5).topics.get(TOPIC)
        if md and md.error is None and md.partitions:
            parts = len(md.partitions)
            break
        time.sleep(1)
    print(f"listening on '{TOPIC}', {parts} partitions, run {run_id}")

    got, bad, skipped = [], 0, 0
    done = set()
    last = time.time()
    while parts == 0 or len(done) < parts:
        msg = c.poll(1.0)
        if msg is None:
            if time.time() - last > IDLE_LIMIT:
                print("no messages for a while, stopping")
                break
            continue
        last = time.time()
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                print(f"kafka error: {msg.error()}")
            continue
        try:
            rec = json.loads(msg.value())
        except (json.JSONDecodeError, TypeError):
            bad += 1
            continue
        if rec.get("run_id") != run_id:
            skipped += 1
            continue
        if rec.get("_eos"):
            done.add(msg.partition())
            continue
        got.append(rec)
        if len(got) % 200 == 0:
            print(f"  consumed {len(got)}")
    c.close()

    with open(CONSUMED, "w", encoding="utf-8") as f:
        for r in got:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    print(f"consumed {len(got)} messages, bad json {bad}, other runs skipped {skipped}")
    stats.put(consumed=len(got), consume_bad=bad)
    return len(got)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", default="manual")
    run(ap.parse_args().run_id)
