# Cold-chain monitoring for pharmacy refrigerators

Design document. Streaming Data Processing, M1 S3, Université Paris Cité, 2026–2027.

Team: Jad Daou, Anasse Saidi.

Repository: https://github.com/jaddaou2003/cold-chain-streaming

## 1. Use case

Vaccines, insulin and many biologics must be stored between 2 °C and 8 °C. A pharmacy that finds a dead fridge in the morning has to throw away the whole stock. Our application watches the fridges of a small network of four pharmacies (eight fridges) in real time.

The result is used by the pharmacist on duty and by the person in charge of maintenance. The decision it supports is simple: move the stock to another fridge and call a technician now, or do nothing. A wrong alert has a cost too (someone gets called for nothing), so the system has to tell a real failure from a door that was opened for a few seconds. That is why the decision is taken on time windows and not on single readings.

Success is measured with two numbers. Time to detection: how long after a compressor fails the pharmacist gets a warning. In our simulation the early warning comes a few minutes after the failure starts, and the critical alert about 9 minutes after (when the 5-minute average passes 8 °C). False alarms: door openings must not raise a critical alert. None did in our tests; the early-warning model flags about 0.6% of normal windows.

## 2. Architecture

![Architecture of the pipeline](architecture.png)

Everything runs on one machine with Docker Compose, one container per component. The Kafka log is the system of record. MongoDB holds derived data that can be rebuilt by replaying the log (within the 7-day retention).

| Blueprint stage | Component | Where it runs |
|---|---|---|
| Collection | `simulator.py` (Kafka producer), `inject.py` (incidents and failures) | container `simulator` |
| Message queuing | Kafka 3.9 in KRaft mode, topic `fridge-readings` | container `kafka` |
| Analysis | Spark Structured Streaming 3.5, two streaming queries | container `spark` (local mode) |
| In-memory store | Spark state store (dedup ids, open windows), checkpointed to disk | container `spark`, volume `checkpoints` |
| Long-term storage | MongoDB 7, four collections | container `mongo` |
| Data access | Streamlit dashboard | container `dashboard`, port 8501 |

What flows between them: JSON events from the simulator to Kafka; Kafka records (key, value, partition, offset, timestamp) to Spark; one micro-batch every 5 seconds from Spark to MongoDB as bulk upserts; MongoDB queries from the dashboard every 3 seconds.

## 3. Technology choices

| Component | Choice | Why | Rejected alternative |
|---|---|---|---|
| Data source | Python simulator with a physical model | Free, controllable: we can trigger a breakdown, a duplicate or a late event on demand for the demo | Public IoT datasets: no failures at the moment we need them, and replaying them would hide the real-time aspect |
| Messaging | Apache Kafka | Persistent, replayable log: this is what makes the restart demo work. Ordering per key (one fridge = one partition). Used in the course | RabbitMQ: a message is gone once consumed, so no replay after a crash |
| Processing | Spark Structured Streaming | Event-time windows, watermarks, dedup and stream-static joins out of the box; checkpoints; seen in the course notebooks | Flink: lower latency, but a 5-second latency is plenty for a fridge and the team knows Spark |
| Storage | MongoDB | Upsert by `_id` makes the sink idempotent; flexible documents for windows and alerts; the dashboard asks for "latest window per fridge", which is one aggregation | Cassandra: good for heavy writes, but our volume is small and its query model makes "latest per fridge" harder |
| Dashboard | Streamlit + Plotly | Pure Python, live refresh with `st.fragment(run_every=3s)`, no extra server to configure | Grafana: no official MongoDB data source in the free edition |
| Deployment | Docker Compose | One command starts everything; same setup on every laptop | Kubernetes: far too heavy for one machine |

## 4. Data model

### Message

Topic `fridge-readings`, 3 partitions, replication factor 1, retention 7 days. The key is `fridge_id`, so all readings of one fridge go to the same partition and keep their order. Three partitions for eight fridges let Spark read with three tasks in parallel.

| Field | Type | Example | Meaning |
|---|---|---|---|
| `event_id` | string (UUID) | `a15de50e-c403-4ec9-...` | Unique id of the reading, used for de-duplication |
| `fridge_id` | string | `F03` | Fridge, also the Kafka key |
| `event_time` | string, ISO-8601 UTC | `2026-12-29T13:34:11.224Z` | When the sensor measured it (event time) |
| `temperature` | double, °C | `5.3` | Measured temperature |
| `humidity` | double, % | `44.0` | Measured relative humidity |
| `seq` | int | `1` | Counter per fridge since the simulator started (-1 for injected test events) |

Example record:

```json
{"event_id": "a15de50e-c403-4ec9-8527-7ef9e664b00e", "fridge_id": "F01",
 "event_time": "2026-12-29T13:34:11.224Z", "temperature": 5.3, "humidity": 44.0, "seq": 1}
```

### Static catalogue

`data/fridges.csv`: `fridge_id, pharmacy, city, content, min_temp, max_temp`. Joined to the stream to know where each fridge is and which range applies.

### MongoDB collections (database `coldchain`)

| Collection | `_id` | Main fields | Written by |
|---|---|---|---|
| `readings` | `event_id` | fridge_id, pharmacy, event_time, temperature, humidity, seq, kafka_partition, kafka_offset, kafka_time, stored_at (TTL 48 h) | query 1, insert-if-absent |
| `fridge_windows` | `fridge_id\|window_start` | window_start, window_end, pharmacy, content, min_temp, max_temp, avg_temp, min_obs, max_obs, std_temp, slope_per_min, trend_corr, avg_humidity, n_readings, coverage_s, status, anomaly | query 2, upsert (latest value wins) |
| `alerts` | `fridge_id\|window_start\|type` | type (TOO_WARM, TOO_COLD, FAILURE_RISK), severity, avg_temp, max_obs, window_start, window_end, active, first_seen | query 2, upsert |
| `metrics` | `query\|batch_id` | input_rows, input_rows_per_s, batch_duration_ms, state_rows, late_rows_dropped, watermark, offsets_behind_latest | monitoring thread |

## 5. Processing logic

Both queries share the same first steps (`spark/processing.py`):

1. Parse: `from_json(value)` with a fixed schema, `event_time` cast to timestamp, rows with missing fields dropped.
2. Watermark: `withWatermark("event_time", "2 minutes")`.
3. De-duplication: `dropDuplicatesWithinWatermark(["event_id"])`.
4. Stream-static join: `join(broadcast(fridges), "fridge_id", "left")`. The catalogue is small, so it is broadcast and the stream is not shuffled.

Query 1, `readings`. Input: the enriched stream. Output: every reading, append, written with `$setOnInsert` on `_id = event_id`. Used for the live chart of raw temperatures.

Query 2, `windows`. Input: the enriched stream. Operations:

```python
enriched.groupBy(window("event_time", "5 minutes", "1 minute"), "fridge_id", <catalogue columns>)
        .agg(avg("temperature"), min, max, stddev_samp, avg("humidity"), count("*"),
             regr_slope(temperature, minutes), corr(temperature, time),
             min("event_time"), max("event_time"))
```

Output mode `update`: each micro-batch emits only the windows that changed. In `foreachBatch`, each window gets a status:

- the window is judged only if it covers at least 180 s of data (`coverage_s`), otherwise WARMING_UP. A window that has just opened with a few warm readings must not raise an alert;
- `avg_temp > max_temp` gives TOO_WARM, `avg_temp < min_temp` gives TOO_COLD (critical);
- otherwise, if the classifier flags the window, FAILURE_RISK (warning).

The window is 5 minutes because a door opening lasts under a minute: it moves a 5-minute average by about 1 °C. A breakdown keeps the temperature rising, so the average passes 8 °C within minutes. The 1-minute slide gives a fresh status every minute.

The classifier (bonus, `ml/train_anomaly.py`) is a random forest trained on 12 simulated hours per fridge, with door openings and breakdowns, cut into the same windows. Features: slope, correlation with time, range, standard deviation, mean humidity. It recognises the shape of a breakdown (steady climb, humidity flat) before the level crosses 8 °C. On held-out fridges, with a 0.8 probability threshold: precision 0.97, recall 0.89, 0.6% false alarms on normal windows, and 82% of failing windows caught while the average was still below 8 °C.

Trigger: every 5 seconds. Monitoring: a thread reads `lastProgress` of both queries and writes batch duration, input rate, state size, late rows dropped and Kafka lag (`maxOffsetsBehindLatest`) to `metrics`. The dashboard shows them.

## 6. Storage and serving

MongoDB fits the access pattern. The writes are upserts by a known key (one window per fridge per minute), and the dashboard's main read is "the latest judged window of each fridge", which is one aggregation (`$match` coverage, `$sort` window_start, `$group` by fridge with `$first`). Indexes on `(fridge_id, window_start)`, `(fridge_id, event_time)` and `(active, window_end)` keep these reads fast. Raw readings expire after 48 hours (TTL index): they are only needed for the live chart, and the Kafka log still holds them for 7 days.

The dashboard pulls: every 3 seconds it re-runs four queries (latest windows, latest readings, the last 20 minutes of readings, the last hour of windows) plus the active alerts and the metrics. End-to-end latency is the 5-second trigger plus up to 3 seconds of refresh.

## 7. Run and test

Start: `docker compose up -d --build` (details in the README). `kafka-init` creates the topic, then the simulator, Spark and the dashboard start.

Tests: `pytest tests` runs the real transformations and the real sink on a file source and an in-memory MongoDB. Six tests: windows and join, duplicate counted once, door versus breakdown, late event corrected within the watermark, event 10 minutes late dropped, idempotent sink. We also replayed 40 simulated minutes (with a breakdown on F03 and a door opening on F05) through the same code to check the alerts and the dashboard.

Monitored during the demo: Kafka lag, batch duration, input rate, late rows dropped (dashboard, Pipeline health), plus the Spark UI on port 4040.

## 8. The three questions

### When is it final?

Event time is `event_time`, set by the sensor when it measures, not by Kafka.

The watermark is 2 minutes. With our simulator, events reach Kafka within milliseconds; the lateness can be checked with `kafka_time - event_time` on the `readings` collection. Real fridge sensors often send through a gateway that buffers readings when the network drops, and a short outage of a minute or so is common. Two minutes tolerates that, while a breakdown alert is still delayed by at most 2 minutes. A bigger watermark would also keep more windows open in the state.

Output mode `update` with a `foreachBatch` sink to MongoDB. A window keeps changing while events arrive. It becomes final once the watermark passes its end, that is 2 minutes after `window_end` in event time. Until then a new value overwrites the old one (upsert on `fridge_id|window_start`).

A straggler less than 2 minutes late is counted: the windows that contain it are recomputed and overwritten. If that brings a window back into range, its alert is kept but marked `active: false`. A straggler more than 2 minutes late is dropped by Spark, both from the windows and from `readings`. Spark counts it in `numRowsDroppedByWatermark`, which the dashboard shows as "Late rows dropped". For a fridge, losing one reading that arrives 10 minutes late is acceptable: the decision it would have changed has already been taken.

### How big is it?

Normal rate: 8 fridges × 1 reading / 2 s = 4 messages per second, about 170 bytes each, so under 1 KB/s and about 350,000 messages per day. To test a peak, `INTERVAL` can be lowered to 0.1 s (80 messages per second). That is still a light load for Spark in local mode; the batch duration on the dashboard shows how much margin is left compared with the 5-second trigger.

What is in the state, and what bounds it:

- the de-duplication state holds the `event_id`s seen within the watermark: 4 per second × about 120 seconds, around 500 ids per query. The watermark bounds it; ids older than the watermark are removed;
- the window state holds the open windows: with 5-minute windows sliding every minute and a 2-minute watermark, each fridge has about 7 open windows, so around 56 rows. The watermark closes and removes them;
- the stream-static join keeps no state: the catalogue is broadcast and read once.

The state therefore grows with the number of fridges and the watermark, not with time. MongoDB grows with time, so readings have a 48-hour TTL; windows and alerts are small (8 fridges × 1,440 windows per day).

### What if it runs twice?

Kafka keeps every message for 7 days. Spark stores its Kafka offsets and its state in the checkpoint directory, one per query.

A crash or a restart (`docker compose kill spark`, then `start`): Spark reads the checkpoint, re-runs the last micro-batch that was not committed, and continues from the last committed offsets. Every message produced while it was down is still in Kafka and is processed in the first batches (`maxOffsetsPerTrigger` limits the size of a catch-up batch). The replayed batch writes the same documents again, and since every write is an upsert on a deterministic `_id`, nothing is doubled.

A duplicate message (the producer retries, or we send the same message twice): the producer uses `enable.idempotence` and `acks=all`, so its own retries do not write twice. A real duplicate that still reaches the topic, like the one `inject.py duplicate` sends, has the same `event_id`. `dropDuplicatesWithinWatermark` drops the second copy before it reaches the windows, and in MongoDB the `readings` document has `_id = event_id`, so it could not be inserted twice anyway.

Where duplicates are suppressed, in short: in the producer (idempotence), in Spark (dedup on `event_id`, bounded by the watermark) and in MongoDB (upserts on deterministic keys).

## 9. Privacy

The stream carries no personal data: fridge ids, temperatures, humidity and timestamps. Pharmacy names and addresses are business data, and the ones in this project are made up. In a real deployment, the only personal data would be the contact details of the pharmacist to alert. They would live in a separate table used to send notifications, never in the stream, the Kafka log or the dashboard. Copies of the data: Kafka (7 days), MongoDB readings (48 hours), MongoDB windows and alerts (kept as the cold-chain record, which pharmacies need for audits).
