"""End-to-end test of the Spark logic, without Kafka or a MongoDB server.

Kafka is replaced by a directory of JSON files (same message format) and
MongoDB by mongomock. The transformations and the sink are the real ones
used by stream_job.py.

    pip install -r tests/requirements.txt
    pytest -q tests
"""
import json
import os
import sys
import time
from datetime import datetime, timedelta

import mongomock
import pytest

os.environ["TZ"] = "UTC"
time.tzset()
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "spark"))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from processing import EVENT_SCHEMA, prepare, to_events, windowed_stats  # noqa: E402
from sinks import MongoSink  # noqa: E402

FRIDGES = os.path.join(os.path.dirname(__file__), "..", "data", "fridges.csv")
T0 = datetime(2026, 12, 29, 10, 0, 0)


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("tests")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def ev(fridge, t, temp, eid=None):
    return {"event_id": eid or f"{fridge}-{t.isoformat()}", "fridge_id": fridge,
            "event_time": t.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
            "temperature": temp, "humidity": 48.0, "seq": 1}


class Harness:
    """Runs both streaming queries on a file source, one 'micro-batch' per drop."""

    def __init__(self, spark, tmp_path):
        self.src = tmp_path / "in"
        self.src.mkdir()
        self.n = 0
        self.db = mongomock.MongoClient()["coldchain"]
        self.sink = MongoSink(self.db, anomaly_model=None, min_coverage_s=180)
        events = to_events(spark.readStream.schema(EVENT_SCHEMA).json(str(self.src))
                           .withColumn("kafka_partition", F.lit(0))
                           .withColumn("kafka_offset", F.lit(0).cast("long")))
        fridges = spark.read.csv(FRIDGES, header=True, inferSchema=True)
        enriched = prepare(events, fridges, "2 minutes")
        stats = windowed_stats(enriched, "5 minutes", "1 minute")
        cp = tmp_path / "cp"
        self.queries = [
            enriched.writeStream.foreachBatch(self.sink.write_readings)
            .option("checkpointLocation", str(cp / "r")).start(),
            stats.writeStream.outputMode("update").foreachBatch(self.sink.write_windows)
            .option("checkpointLocation", str(cp / "w")).start(),
        ]

    def drop(self, events):
        self.n += 1
        path = self.src / f"batch-{self.n:03d}.json"
        tmp = self.src / f".tmp-{self.n}"
        tmp.write_text("\n".join(json.dumps(e) for e in events))
        tmp.rename(path)
        for q in self.queries:
            q.processAllAvailable()
        # one empty trigger lets Spark apply the watermark advanced by this batch
        for q in self.queries:
            q.processAllAvailable()

    def window(self, fridge, start):
        return self.db.fridge_windows.find_one({"_id": f"{fridge}|{start.strftime('%Y-%m-%dT%H:%M:%S')}"})

    def stop(self):
        for q in self.queries:
            q.stop()


@pytest.fixture
def h(spark, tmp_path):
    harness = Harness(spark, tmp_path)
    yield harness
    harness.stop()


def steady(fridge, start, minutes, temp, step_s=10):
    return [ev(fridge, start + timedelta(seconds=i), temp) for i in range(0, int(minutes * 60), step_s)]


def test_windows_and_join(h):
    h.drop(steady("F01", T0, 5, 5.0))
    w = h.window("F01", T0)
    assert w is not None
    assert w["n_readings"] == 30
    assert w["avg_temp"] == pytest.approx(5.0)
    assert w["pharmacy"] == "Pharmacie des Lilas"  # from the stream-static join
    assert w["status"] == "OK"
    assert h.db.readings.count_documents({}) == 30


def test_duplicate_is_counted_once(h):
    events = steady("F01", T0, 5, 5.0)
    dup = ev("F01", T0 + timedelta(seconds=125), 30.0, eid="same-id")
    h.drop(events + [dup])
    h.drop([dup])  # the injected failure: the same message a second time
    assert h.db.readings.count_documents({"_id": "same-id"}) == 1
    assert h.window("F01", T0)["n_readings"] == 31


def test_breakdown_raises_alert_but_door_does_not(h):
    door = steady("F02", T0, 5, 5.0)
    for e in door[12:15]:          # 30 seconds at 11 °C: door opened
        e["temperature"] = 11.0
    broken = [ev("F03", T0 + timedelta(seconds=s), 5.0 + s / 20) for s in range(0, 300, 10)]
    h.drop(door + broken)
    assert h.window("F02", T0)["status"] == "OK"
    assert h.window("F03", T0)["status"] == "TOO_WARM"
    alert = h.db.alerts.find_one({"fridge_id": "F03", "type": "TOO_WARM"})
    assert alert["active"] is True and alert["severity"] == "critical"
    assert h.db.alerts.count_documents({"fridge_id": "F02"}) == 0


def test_late_event_within_watermark_corrects_window(h):
    h.drop(steady("F04", T0, 5, 5.0))
    h.drop(steady("F04", T0 + timedelta(minutes=5), 1, 5.0))      # watermark ~ T0+3:50
    before = h.window("F04", T0 + timedelta(minutes=4))["n_readings"]
    h.drop([ev("F04", T0 + timedelta(minutes=4, seconds=5), 5.0, eid="late-1min")])
    assert h.window("F04", T0 + timedelta(minutes=4))["n_readings"] == before + 1


def test_event_10_minutes_late_is_dropped(h):
    h.drop(steady("F05", T0, 15, 5.0, step_s=30))                # watermark ~ T0+12:30
    before = h.window("F05", T0 + timedelta(minutes=1))
    h.drop([ev("F05", T0 + timedelta(minutes=2), 40.0, eid="late-10min")])
    after = h.window("F05", T0 + timedelta(minutes=1))
    assert after["n_readings"] == before["n_readings"]
    assert after["avg_temp"] == before["avg_temp"]
    assert h.db.readings.count_documents({"_id": "late-10min"}) == 0


def test_sink_is_idempotent(spark, h):
    df = spark.createDataFrame([ev("F06", T0, 5.0)]).select(
        "event_id", "fridge_id", F.to_timestamp("event_time").alias("event_time"),
        "temperature", "humidity", "seq",
        F.lit("Pharmacie Montsouris").alias("pharmacy"),
        F.lit(0).alias("kafka_partition"), F.lit(0).alias("kafka_offset"))
    h.sink.write_readings(df, 1)
    h.sink.write_readings(df, 1)  # batch replayed after a crash
    assert h.db.readings.count_documents({"fridge_id": "F06"}) == 1
