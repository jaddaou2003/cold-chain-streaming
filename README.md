# Cold-chain monitoring for pharmacy refrigerators

Final project for Streaming Data Processing (M1 S3, Université Paris Cité, 2026–2027).
Team: Jad Daou, Anasse Saidi.

Vaccines, insulin and many biologics must stay between 2 °C and 8 °C. This
pipeline watches the fridges of a small pharmacy network in real time and tells
the pharmacist when a fridge is really failing, as opposed to a door that was
opened for a few seconds.

```
simulator.py ──► Kafka (fridge-readings) ──► Spark Structured Streaming ──► MongoDB ──► Streamlit dashboard
                    3 partitions                watermark 2 min                readings      live, refresh 3 s
                    key = fridge_id             dedup on event_id              fridge_windows
                                                join with fridges.csv          alerts
                                                windows 5 min / 1 min          metrics
                                                threshold rules + ML model
```

![Architecture](docs/architecture.png)

The full design (data model, processing logic, the three questions, privacy)
is in [docs/design_document.md](docs/design_document.md), also as a Word file
in `docs/`.

## What is in the repository

| Path | What it does |
|---|---|
| `simulator/simulator.py` | Kafka producer: one reading per fridge every 2 s, random door openings |
| `simulator/model.py` | Physical model of a fridge (normal, door open, breakdown) |
| `simulator/inject.py` | Incidents and failures for the demo: breakdown, door, duplicate, late event |
| `spark/stream_job.py` | The Spark job: two streaming queries, checkpoints, metrics |
| `spark/processing.py` | Parsing, watermark, de-duplication, stream-static join, sliding windows |
| `spark/sinks.py` | Idempotent upserts to MongoDB, alert logic, monitoring metrics |
| `spark/anomaly.py` | Loads the early-failure classifier and applies it to each window |
| `ml/train_anomaly.py` | Trains that classifier on simulated data (`spark/model/failure_model.joblib`) |
| `dashboard/app.py` | Streamlit dashboard reading MongoDB |
| `data/fridges.csv` | Static catalogue: fridge, pharmacy, content, allowed range |
| `tests/test_pipeline.py` | Tests of the Spark logic without Kafka (file source + in-memory MongoDB) |
| `docker-compose.yml` | Kafka, MongoDB, simulator, Spark, dashboard |

## Run it

Requirements: Docker Desktop (or Docker Engine with the compose plugin), about
4 GB of free RAM, and an internet connection the first time (images, Python
packages and the Spark Kafka connector are downloaded once).

```bash
git clone https://github.com/jaddaou2003/cold-chain-streaming.git
cd cold-chain-streaming
docker compose up -d --build
```

Then open:

- the dashboard: http://localhost:8501
- the Spark UI: http://localhost:4040

The first start of the `spark` container takes a minute or two (it downloads
the Kafka connector). A window is judged once it holds 3 minutes of data, so the
statuses on the dashboard turn from "Waiting for data" to "OK" after about 3
minutes.

Useful commands:

```bash
docker compose ps                     # everything should be "running" (kafka-init "exited (0)")
docker compose logs -f spark          # one line per micro-batch: rows, duration, watermark, late rows dropped
docker compose logs -f simulator      # current temperature of every fridge every 30 s
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic fridge-readings --max-messages 5
docker compose exec mongo mongosh coldchain --eval 'db.alerts.find({active:true}).limit(5)'
docker compose down                   # stop (keeps data); add -v to delete Kafka, MongoDB and checkpoints
```

### Without Docker

If you prefer the course setup (local Kafka on `localhost:9092`, local MongoDB
on `localhost:27017`), create the topic, then run each part in its own terminal:

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic fridge-readings --partitions 3 --replication-factor 1
pip install -r simulator/requirements.txt -r spark/requirements.txt -r dashboard/requirements.txt

cd simulator && python simulator.py
cd spark && spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 stream_job.py
cd dashboard && streamlit run app.py
```

## Demo script (7 minutes)

Run the injections inside the simulator container. Each one is something the
course asks us to show, plus what to say about it.

1. Normal operation. Show the dashboard: 8 fridges, raw readings with door-opening
   spikes, 5-minute averages that stay inside the band. A door opening goes to
   9–10 °C for a few seconds and raises nothing.

2. A real incident: compressor failure.
   ```bash
   docker compose exec simulator python inject.py breakdown F03 --minutes 15
   ```
   F03 starts warming. After a few minutes the ML model flags it as "Failure risk"
   (orange), several minutes before the 5-minute average crosses 8 °C and the
   critical "Too warm" alert (red) appears.

3. Injected failure 1: kill the Spark job and restart it from the checkpoint.
   ```bash
   docker compose kill spark        # the simulator keeps writing to Kafka
   # wait 30-60 s, the dashboard stops moving
   docker compose start spark
   docker compose logs -f spark     # the first batch is bigger: it catches up from the last committed offsets
   ```
   Nothing is lost (Kafka kept the messages) and nothing is counted twice (the
   last batch is replayed with the same `_id`s, the upserts overwrite).

4. Injected failure 2: the same message twice.
   ```bash
   docker compose exec simulator python inject.py duplicate F01
   docker compose exec mongo mongosh coldchain --eval 'db.readings.countDocuments({seq:-1, fridge_id:"F01"})'
   ```
   The script prints the event_id. Kafka holds two copies, MongoDB holds one,
   and the window counts it once (`dropDuplicatesWithinWatermark` on `event_id`).

5. Injected failure 3: an event 10 minutes late.
   ```bash
   docker compose exec simulator python inject.py late F02 --minutes 10 --temperature 15
   ```
   It is older than the 2-minute watermark, so Spark drops it: the F02 window from
   10 minutes ago does not change, and "Late rows dropped" goes up in Pipeline
   health. For comparison, `--minutes 1` is within the watermark and the window
   that contains it is corrected.

Keep a screen recording of this run as a backup in case the live demo fails.

## Tests

The Spark logic is tested without Kafka or a MongoDB server: a directory of JSON
files replaces the topic and mongomock replaces MongoDB.

```bash
pip install -r tests/requirements.txt
pytest -q tests
```

The six tests cover the windows and the join, a duplicate counted once, a door
opening (no alert) versus a breakdown (alert), a late event corrected within the
watermark, an event 10 minutes late dropped, and the idempotent sink.

## Configuration

All settings are environment variables in `docker-compose.yml`:

| Variable | Default | Meaning |
|---|---|---|
| `INTERVAL` | 2.0 | seconds between two readings of one fridge (lower it to test a higher rate) |
| `WATERMARK` | 2 minutes | how late an event may be and still be counted |
| `WINDOW` / `SLIDE` | 5 minutes / 1 minute | sliding window size and step |
| `TRIGGER` | 5 seconds | micro-batch interval |
| `MIN_COVERAGE_S` | 180 | a window is judged only once it covers 3 minutes of data |
| `REFRESH_S` | 3 | dashboard refresh period |

To retrain the classifier: `pip install -r tests/requirements.txt && python ml/train_anomaly.py`.
