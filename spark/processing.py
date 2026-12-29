"""Streaming transformations, independent of the source and of the sink.

stream_job.py plugs them between Kafka and MongoDB; tests/test_pipeline.py
plugs them between JSON files and an in-memory MongoDB.

    raw Kafka records
      -> parse_kafka()        JSON value -> typed columns, event_time as timestamp
      -> prepare()            watermark on event_time + drop duplicate event_id
                              + stream-static join with the fridge catalogue
      -> windowed_stats()     sliding windows per fridge (avg, min, max, ...)
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType,
                               StructField, StructType)

# Schema of one message in the fridge-readings topic.
EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("fridge_id", StringType(), False),
    StructField("event_time", StringType(), False),  # ISO-8601 UTC, parsed below
    StructField("temperature", DoubleType(), True),
    StructField("humidity", DoubleType(), True),
    StructField("seq", IntegerType(), True),
])


def parse_kafka(raw: DataFrame) -> DataFrame:
    """Kafka records (key, value, partition, offset, timestamp) -> events."""
    parsed = raw.select(
        F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_time"),  # when the broker received it
    )
    return to_events(parsed.select("e.*", "kafka_partition", "kafka_offset", "kafka_time"))


def to_events(df: DataFrame) -> DataFrame:
    """Cast event_time to a timestamp and drop records that could not be parsed."""
    return (df
            .withColumn("event_time", F.to_timestamp("event_time"))
            .where(F.col("event_id").isNotNull()
                   & F.col("fridge_id").isNotNull()
                   & F.col("event_time").isNotNull()
                   & F.col("temperature").isNotNull()))


def prepare(events: DataFrame, fridges: DataFrame, watermark: str = "2 minutes") -> DataFrame:
    """Watermark + de-duplication + join with the static fridge catalogue.

    - withWatermark: Spark keeps state for events up to `watermark` older than
      the latest event time seen. Older events are dropped.
    - dropDuplicatesWithinWatermark: the same event_id seen twice (producer
      retry, replay, the injected duplicate) is only kept once. The state that
      remembers the ids is bounded by the watermark.
    - broadcast join: the catalogue is small, so every executor gets a copy
      and the stream is not shuffled for the join.
    """
    deduped = (events
               .withWatermark("event_time", watermark)
               .dropDuplicatesWithinWatermark(["event_id"]))
    return deduped.join(F.broadcast(fridges), on="fridge_id", how="left")


def windowed_stats(enriched: DataFrame, window: str = "5 minutes", slide: str = "1 minute") -> DataFrame:
    """Sliding window aggregation per fridge.

    A 5-minute window that slides every minute: each reading belongs to
    5 windows. One warm reading (door opened) barely moves a 5-minute
    average; a breakdown pushes it over the limit within a few minutes.
    """
    agg = (enriched
           .groupBy(F.window("event_time", window, slide).alias("w"),
                    "fridge_id", "pharmacy", "city", "content", "min_temp", "max_temp")
           .agg(F.avg("temperature").alias("avg_temp"),
                F.min("temperature").alias("min_obs"),
                F.max("temperature").alias("max_obs"),
                F.stddev_samp("temperature").alias("std_temp"),
                F.avg("humidity").alias("avg_humidity"),
                F.count("*").alias("n_readings"),
                # trend in °C per minute (least-squares slope over the window)
                F.regr_slope("temperature", F.col("event_time").cast("double") / 60.0).alias("slope"),
                # how well a straight line explains the window: close to 1 for a steady
                # climb (failing compressor), low for a spike (door opened)
                F.corr("temperature", F.col("event_time").cast("double")).alias("trend_corr"),
                F.min("event_time").alias("first_event"),
                F.max("event_time").alias("last_event")))
    return agg.select(
        F.col("w.start").alias("window_start"),
        F.col("w.end").alias("window_end"),
        "fridge_id", "pharmacy", "city", "content", "min_temp", "max_temp",
        F.round("avg_temp", 3).alias("avg_temp"),
        "min_obs", "max_obs",
        F.round(F.coalesce("std_temp", F.lit(0.0)), 3).alias("std_temp"),
        F.round("avg_humidity", 2).alias("avg_humidity"),
        "n_readings",
        F.round(F.coalesce("slope", F.lit(0.0)), 4).alias("slope_per_min"),
        F.round(F.coalesce("trend_corr", F.lit(0.0)), 4).alias("trend_corr"),
        (F.col("last_event").cast("long") - F.col("first_event").cast("long")).alias("coverage_s"),
    )
