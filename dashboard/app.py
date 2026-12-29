"""Live dashboard: reads MongoDB and refreshes every few seconds.

    streamlit run app.py
"""
import os
from datetime import datetime, timedelta, timezone

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from pymongo import MongoClient

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "coldchain")
REFRESH_S = int(os.getenv("REFRESH_S", "3"))
MIN_COVERAGE_S = int(os.getenv("MIN_COVERAGE_S", "180"))
LOW, HIGH = 2.0, 8.0

STATUS_STYLE = {
    "OK": ("#1a7f37", "OK"),
    "WARMING_UP": ("#6e7781", "Waiting for data"),
    "FAILURE_RISK": ("#bf8700", "Failure risk"),
    "TOO_WARM": ("#cf222e", "Too warm"),
    "TOO_COLD": ("#0969da", "Too cold"),
    "NO_DATA": ("#6e7781", "No data"),
}

st.set_page_config(page_title="Cold-chain monitor", layout="wide")


@st.cache_resource
def get_db():
    return MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000)[MONGO_DB]


def utcnow():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def latest_windows(db):
    """For each fridge, the most recent window that holds enough data to be judged."""
    pipeline = [
        {"$match": {"coverage_s": {"$gte": MIN_COVERAGE_S}}},
        {"$sort": {"window_start": -1}},
        {"$group": {"_id": "$fridge_id", "doc": {"$first": "$$ROOT"}}},
    ]
    return {d["_id"]: d["doc"] for d in db.fridge_windows.aggregate(pipeline)}


def latest_readings(db):
    pipeline = [
        {"$sort": {"event_time": -1}},
        {"$group": {"_id": "$fridge_id", "doc": {"$first": "$$ROOT"}}},
    ]
    return {d["_id"]: d["doc"] for d in db.readings.aggregate(pipeline)}


def readings_df(db, since):
    rows = list(db.readings.find({"event_time": {"$gte": since}},
                                 {"_id": 0, "fridge_id": 1, "event_time": 1, "temperature": 1}))
    return pd.DataFrame(rows)


def windows_df(db, since):
    rows = list(db.fridge_windows.find({"window_end": {"$gte": since}, "coverage_s": {"$gte": MIN_COVERAGE_S}},
                                       {"_id": 0, "fridge_id": 1, "window_end": 1, "avg_temp": 1}))
    return pd.DataFrame(rows)


def tile(col, fid, window, reading):
    status = window["status"] if window else "NO_DATA"
    color, label = STATUS_STYLE.get(status, ("#6e7781", status))
    now_temp = f"{reading['temperature']:.1f} °C" if reading else "–"
    avg = f"{window['avg_temp']:.1f} °C" if window else "–"
    where = (window or {}).get("pharmacy") or (reading or {}).get("pharmacy") or ""
    col.markdown(
        f"""<div style="border:1px solid #d0d7de;border-left:6px solid {color};border-radius:6px;padding:10px 12px;margin-bottom:8px">
        <div style="font-weight:600">{fid} <span style="font-weight:400;color:#57606a">· {where}</span></div>
        <div style="font-size:26px;font-weight:600;margin:2px 0">{now_temp}</div>
        <div style="color:#57606a;font-size:13px">5-min average {avg}</div>
        <div style="color:{color};font-weight:600;font-size:13px;margin-top:4px">{label}</div></div>""",
        unsafe_allow_html=True)


def band(fig):
    fig.add_hrect(y0=LOW, y1=HIGH, fillcolor="#1a7f37", opacity=0.06, line_width=0)
    for y in (LOW, HIGH):
        fig.add_hline(y=y, line_dash="dash", line_color="#cf222e", line_width=1)
    fig.update_layout(height=330, margin=dict(l=10, r=10, t=30, b=10), legend_title_text="",
                      xaxis_title=None, yaxis_title="°C")
    return fig


@st.fragment(run_every=REFRESH_S)
def live():
    db = get_db()
    now = utcnow()
    try:
        windows, readings = latest_windows(db), latest_readings(db)
    except Exception as exc:
        st.error(f"Cannot reach MongoDB at {MONGO_URI}: {exc}")
        return

    fridge_ids = sorted(set(windows) | set(readings))
    if not fridge_ids:
        st.info("No data yet. Start the simulator and the Spark job.")
        return

    n_alert = sum(1 for w in windows.values() if w["status"] in ("TOO_WARM", "TOO_COLD"))
    n_risk = sum(1 for w in windows.values() if w["status"] == "FAILURE_RISK")
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Fridges reporting", len(readings))
    c2.metric("Out of range", n_alert)
    c3.metric("Failure risk", n_risk)
    c4.metric("Last update (UTC)", now.strftime("%H:%M:%S"))

    cols = st.columns(4)
    for i, fid in enumerate(fridge_ids):
        tile(cols[i % 4], fid, windows.get(fid), readings.get(fid))

    left, right = st.columns(2)
    raw = readings_df(db, now - timedelta(minutes=20))
    if not raw.empty:
        fig = px.line(raw.sort_values("event_time"), x="event_time", y="temperature", color="fridge_id",
                      title="Raw readings, last 20 minutes")
        left.plotly_chart(band(fig), use_container_width=True, key="raw")
    win = windows_df(db, now - timedelta(minutes=60))
    if not win.empty:
        fig = px.line(win.sort_values("window_end"), x="window_end", y="avg_temp", color="fridge_id",
                      title="5-minute average (sliding every minute), last hour")
        right.plotly_chart(band(fig), use_container_width=True, key="win")

    st.subheader("Active alerts")
    alerts = list(db.alerts.find({"active": True, "window_end": {"$gte": now - timedelta(hours=2)}})
                  .sort("window_end", -1).limit(200))
    if alerts:
        df = pd.DataFrame(alerts)
        df = (df.sort_values("window_end", ascending=False)
                .drop_duplicates(["fridge_id", "type"])
                [["fridge_id", "pharmacy", "content", "type", "severity", "avg_temp", "max_obs",
                  "window_start", "window_end", "first_seen"]])
        st.dataframe(df, hide_index=True, use_container_width=True)
    else:
        st.write("No active alert.")

    st.subheader("Pipeline health")
    m = pd.DataFrame(list(db.metrics.find({"ts": {"$gte": now - timedelta(minutes=15)}}, {"_id": 0})))
    if m.empty:
        st.write("No metrics yet.")
        return
    h1, h2, h3, h4 = st.columns(4)
    last = m.sort_values("ts").groupby("query").last()
    if "windows" in last.index:
        w = last.loc["windows"]
        h1.metric("Input rate", f"{w['input_rows_per_s']:.1f} rows/s")
        h2.metric("Batch duration", f"{w['batch_duration_ms'] or 0:.0f} ms")
        h3.metric("Late rows dropped (15 min)", int(m[m["query"] == "windows"]["late_rows_dropped"].sum()))
        lag = w.get("offsets_behind_latest")
        h4.metric("Kafka lag", "–" if pd.isna(lag) else f"{lag:.0f} msgs")
    fig = go.Figure()
    for q, g in m.sort_values("ts").groupby("query"):
        fig.add_trace(go.Scatter(x=g["ts"], y=g["batch_duration_ms"], name=f"{q} batch ms", mode="lines"))
    fig.update_layout(height=230, margin=dict(l=10, r=10, t=10, b=10), yaxis_title="ms")
    st.plotly_chart(fig, use_container_width=True, key="health")


st.title("Cold-chain monitor")
st.caption("Pharmacy refrigerators, 2–8 °C. Kafka → Spark Structured Streaming → MongoDB.")
live()
