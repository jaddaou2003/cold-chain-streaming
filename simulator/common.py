"""Helpers shared by simulator.py and inject.py."""
import csv
import json
import os
import uuid
from datetime import datetime, timezone

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("TOPIC", "fridge-readings")
FRIDGES_CSV = os.getenv("FRIDGES_CSV", os.path.join(os.path.dirname(__file__), "..", "data", "fridges.csv"))
CONTROL_FILE = os.getenv("CONTROL_FILE", "/tmp/cold-chain-control.jsonl")


def load_fridge_ids(path=FRIDGES_CSV):
    with open(path, newline="", encoding="utf-8") as f:
        return [row["fridge_id"] for row in csv.DictReader(f)]


def iso_utc(dt):
    """2026-12-29T13:05:12.345Z: the event-time format used in every message."""
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def make_event(fridge_id, temperature, humidity, seq, event_time=None):
    """Build one message. The event_id is unique: it is what the Spark job
    uses to drop duplicates, and what MongoDB uses as the document _id."""
    event_time = event_time or datetime.now(timezone.utc)
    return {
        "event_id": str(uuid.uuid4()),
        "fridge_id": fridge_id,
        "event_time": iso_utc(event_time),
        "temperature": temperature,
        "humidity": humidity,
        "seq": seq,
    }


def make_producer(bootstrap=KAFKA_BOOTSTRAP):
    from confluent_kafka import Producer

    return Producer({
        "bootstrap.servers": bootstrap,
        # acks=all + idempotence: a retry inside the producer never writes
        # the same message twice to the log.
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 50,
        "client.id": "cold-chain-simulator",
    })


def send(producer, topic, event):
    # Key = fridge_id, so all readings of one fridge go to the same partition
    # and stay in order.
    producer.produce(topic, key=event["fridge_id"], value=json.dumps(event).encode("utf-8"))
    producer.poll(0)
