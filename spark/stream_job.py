"""Spark Structured Streaming job: Kafka -> Spark -> MongoDB.

Two streaming queries read the same topic:
  readings : every de-duplicated reading, enriched with the catalogue
  windows  : 5-minute sliding windows per fridge -> statuses and alerts

Both write through foreachBatch with idempotent upserts (see sinks.py) and
keep their own checkpoint, so the job can be killed and restarted: it
resumes from the last committed Kafka offsets.

Run with Docker Compose (see README), or locally:
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 stream_job.py
"""
import os
import threading
import time

os.environ.setdefault("TZ", "UTC")
time.tzset()

from pymongo import MongoClient  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

from anomaly import load_model  # noqa: E402
from processing import parse_kafka, prepare, windowed_stats  # noqa: E402
from sinks import MongoSink  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("TOPIC", "fridge-readings")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "coldchain")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", os.path.join(HERE, "..", "checkpoints"))
FRIDGES_CSV = os.getenv("FRIDGES_CSV", os.path.join(HERE, "..", "data", "fridges.csv"))
MODEL_PATH = os.getenv("MODEL_PATH", os.path.join(HERE, "model", "failure_model.joblib"))
WATERMARK = os.getenv("WATERMARK", "2 minutes")
WINDOW = os.getenv("WINDOW", "5 minutes")
SLIDE = os.getenv("SLIDE", "1 minute")
TRIGGER = os.getenv("TRIGGER", "5 seconds")
MIN_COVERAGE_S = int(os.getenv("MIN_COVERAGE_S", "180"))
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "earliest")


def main():
    spark = (SparkSession.builder
             .appName("cold-chain-monitoring")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    db = MongoClient(MONGO_URI)[MONGO_DB]
    model = load_model(MODEL_PATH)
    sink = MongoSink(db, anomaly_model=model, min_coverage_s=MIN_COVERAGE_S)
    sink.ensure_indexes()
    print(f"[spark] anomaly model: {'loaded' if model is not None else 'not found, disabled'}")

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option("subscribe", TOPIC)
           .option("startingOffsets", STARTING_OFFSETS)  # only used on the very first run
           .option("failOnDataLoss", "false")
           .option("maxOffsetsPerTrigger", "20000")      # bounds a catch-up batch after a restart
           .load())

    fridges = spark.read.csv(FRIDGES_CSV, header=True, inferSchema=True)
    enriched = prepare(parse_kafka(raw), fridges, WATERMARK)
    stats = windowed_stats(enriched, WINDOW, SLIDE)

    readings_q = (enriched.writeStream
                  .queryName("readings")
                  .foreachBatch(sink.write_readings)
                  .option("checkpointLocation", os.path.join(CHECKPOINT_DIR, "readings"))
                  .trigger(processingTime=TRIGGER)
                  .start())

    windows_q = (stats.writeStream
                 .queryName("windows")
                 .outputMode("update")  # only the windows that changed in this batch
                 .foreachBatch(sink.write_windows)
                 .option("checkpointLocation", os.path.join(CHECKPOINT_DIR, "windows"))
                 .trigger(processingTime=TRIGGER)
                 .start())

    def report_metrics():
        last = {}
        while True:
            time.sleep(5)
            for q in (readings_q, windows_q):
                p = q.lastProgress
                if p and last.get(q.name) != p.get("batchId"):
                    last[q.name] = p.get("batchId")
                    try:
                        sink.write_metrics(p)
                    except Exception as exc:  # monitoring must never kill the job
                        print(f"[spark] metrics write failed: {exc}")
                    dropped = sum(s.get("numRowsDroppedByWatermark", 0) for s in p.get("stateOperators", []))
                    print(f"[spark] {q.name} batch={p.get('batchId')} rows={p.get('numInputRows')} "
                          f"duration={p.get('durationMs', {}).get('triggerExecution')}ms "
                          f"watermark={p.get('eventTime', {}).get('watermark')} late_dropped={dropped}")

    threading.Thread(target=report_metrics, daemon=True).start()
    print(f"[spark] reading {KAFKA_BOOTSTRAP}/{TOPIC}, window {WINDOW} sliding {SLIDE}, "
          f"watermark {WATERMARK}, checkpoints in {CHECKPOINT_DIR}")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
