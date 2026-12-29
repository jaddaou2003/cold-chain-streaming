"""Writes each micro-batch to MongoDB, idempotently.

Every write is an upsert on a deterministic _id, so replaying a micro-batch
after a crash (Spark re-runs the last batch from the checkpoint) rewrites the
same documents instead of adding new ones:

    readings        _id = event_id                      ($setOnInsert)
    fridge_windows  _id = fridge_id|window_start        ($set: latest value wins)
    alerts          _id = fridge_id|window_start|type   ($set, active true/false)
"""
from datetime import datetime, timezone

from pymongo import ASCENDING, DESCENDING, UpdateOne

LIMIT_ALERTS = ("TOO_WARM", "TOO_COLD")
ALL_ALERTS = LIMIT_ALERTS + ("FAILURE_RISK",)


def _utcnow():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def window_key(fridge_id, window_start):
    return f"{fridge_id}|{window_start.strftime('%Y-%m-%dT%H:%M:%S')}"


def classify(row, min_coverage_s, anomaly_flag=False):
    """Alert types raised by one window. A window is only judged once it holds
    at least `min_coverage_s` seconds of data, so a window that has just opened
    with a few warm readings (door opening) does not raise an alert."""
    if row["coverage_s"] is None or row["coverage_s"] < min_coverage_s:
        return []
    alerts = []
    if row["max_temp"] is not None and row["avg_temp"] > row["max_temp"]:
        alerts.append("TOO_WARM")
    if row["min_temp"] is not None and row["avg_temp"] < row["min_temp"]:
        alerts.append("TOO_COLD")
    if anomaly_flag and not alerts:  # early warning, only while the threshold rule is silent
        alerts.append("FAILURE_RISK")
    return alerts


class MongoSink:
    def __init__(self, db, anomaly_model=None, min_coverage_s=180):
        self.db = db
        self.model = anomaly_model
        self.min_coverage_s = min_coverage_s

    def ensure_indexes(self, readings_ttl_hours=48):
        self.db.readings.create_index([("fridge_id", ASCENDING), ("event_time", DESCENDING)])
        self.db.readings.create_index("stored_at", expireAfterSeconds=readings_ttl_hours * 3600)
        self.db.fridge_windows.create_index([("fridge_id", ASCENDING), ("window_start", DESCENDING)])
        self.db.alerts.create_index([("active", ASCENDING), ("window_end", DESCENDING)])
        self.db.metrics.create_index([("query", ASCENDING), ("ts", DESCENDING)])

    # ---------- query 1: raw readings ----------
    def write_readings(self, batch_df, batch_id):
        rows = [r.asDict() for r in batch_df.collect()]
        if not rows:
            return
        now = _utcnow()
        ops = []
        for r in rows:
            doc = {k: r.get(k) for k in ("fridge_id", "pharmacy", "event_time", "temperature",
                                          "humidity", "seq", "kafka_partition", "kafka_offset",
                                          "kafka_time")}
            doc["stored_at"] = now
            doc["batch_id"] = batch_id
            ops.append(UpdateOne({"_id": r["event_id"]}, {"$setOnInsert": doc}, upsert=True))
        self.db.readings.bulk_write(ops, ordered=False)

    # ---------- query 2: windows and alerts ----------
    def write_windows(self, batch_df, batch_id):
        rows = [r.asDict() for r in batch_df.collect()]
        if not rows:
            return
        flags = self._anomaly_flags(rows)
        now = _utcnow()
        window_ops, alert_ops = [], []
        for r, flag in zip(rows, flags):
            key = window_key(r["fridge_id"], r["window_start"])
            alerts = classify(r, self.min_coverage_s, flag)
            status = alerts[0] if alerts else ("OK" if r["coverage_s"] >= self.min_coverage_s else "WARMING_UP")
            doc = dict(r)
            doc.update(status=status, anomaly=bool(flag), updated_at=now, batch_id=batch_id)
            window_ops.append(UpdateOne({"_id": key}, {"$set": doc}, upsert=True))

            for kind in ALL_ALERTS:
                alert_id = f"{key}|{kind}"
                if kind in alerts:
                    alert_ops.append(UpdateOne(
                        {"_id": alert_id},
                        {"$set": {"fridge_id": r["fridge_id"], "pharmacy": r["pharmacy"],
                                  "city": r["city"], "content": r["content"], "type": kind,
                                  "severity": "critical" if kind in LIMIT_ALERTS else "warning",
                                  "window_start": r["window_start"], "window_end": r["window_end"],
                                  "avg_temp": r["avg_temp"], "max_obs": r["max_obs"],
                                  "active": True, "updated_at": now},
                         "$setOnInsert": {"first_seen": now}},
                        upsert=True))
                else:
                    # a late event can bring a window back into range: the alert
                    # is kept for the record but marked inactive (no upsert)
                    alert_ops.append(UpdateOne({"_id": alert_id, "active": True},
                                               {"$set": {"active": False, "updated_at": now}}))
        self.db.fridge_windows.bulk_write(window_ops, ordered=False)
        if alert_ops:
            self.db.alerts.bulk_write(alert_ops, ordered=False)

    def _anomaly_flags(self, rows):
        if self.model is None:
            return [False] * len(rows)
        from anomaly import features, is_anomaly
        ready = [r["coverage_s"] is not None and r["coverage_s"] >= self.min_coverage_s for r in rows]
        idx = [i for i, ok in enumerate(ready) if ok]
        flags = [False] * len(rows)
        if idx:
            preds = is_anomaly(self.model, [features(rows[i]) for i in idx])
            for i, p in zip(idx, preds):
                flags[i] = bool(p)
        return flags

    # ---------- monitoring ----------
    def write_metrics(self, progress):
        """Store the useful part of StreamingQuery.lastProgress."""
        if not progress:
            return
        source = (progress.get("sources") or [{}])[0]
        src_metrics = source.get("metrics") or {}
        state = progress.get("stateOperators") or []
        doc = {
            "query": progress.get("name"),
            "batch_id": progress.get("batchId"),
            "ts": _utcnow(),
            "input_rows": progress.get("numInputRows", 0),
            "input_rows_per_s": round(progress.get("inputRowsPerSecond", 0.0) or 0.0, 2),
            "processed_rows_per_s": round(progress.get("processedRowsPerSecond", 0.0) or 0.0, 2),
            "batch_duration_ms": (progress.get("durationMs") or {}).get("triggerExecution"),
            "state_rows": sum(s.get("numRowsTotal", 0) for s in state),
            "late_rows_dropped": sum(s.get("numRowsDroppedByWatermark", 0) for s in state),
            "watermark": (progress.get("eventTime") or {}).get("watermark"),
            "offsets_behind_latest": _to_float(src_metrics.get("maxOffsetsBehindLatest")),
        }
        self.db.metrics.update_one({"_id": f"{doc['query']}|{doc['batch_id']}"},
                                   {"$set": doc}, upsert=True)


def _to_float(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None
