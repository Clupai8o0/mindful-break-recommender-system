from __future__ import annotations
import paho.mqtt.client as mqtt
import streamlit as st
import pandas as pd
import matplotlib.pyplot as plt
import json
import os
import time
import threading
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import Deque, Dict, Optional, Tuple

import matplotlib
matplotlib.use("Agg")

# ---------------- Config ----------------
MQTT_HOST = os.getenv("MQTT_HOST", "10.26.22.44")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
DEVICE_ID_DEFAULT = os.getenv("DEVICE_ID", "clupai")

PPG_WINDOW_MS = 20_000
HRV_WINDOW_MS = 24 * 60 * 60 * 1000
POSTURE_WINDOW_MS = 24 * 60 * 60 * 1000
BASELINE_PATH = Path("/home/pi/mindful-break/data/state/baseline.json")

FINGER_HINT_STALE_MS = 10_000  # if no BPM within this, show hint

# --------------- Page ---------------
st.set_page_config(page_title="Mindful Break Dashboard", layout="wide", page_icon="🧘")
st.title("🧘 Mindful Break — Live Dashboard")

# --------------- Sidebar ------------
with st.sidebar:
    st.header("Controls")
    mode = st.radio("Mode", ["Live", "Replay from file"], index=0)
    device_id = st.text_input("Device ID (for badges)", value=DEVICE_ID_DEFAULT)
    time_filter = st.radio("Time filter (metrics)", ["Last 10 min", "Today"], index=0)
    ppg_secs = st.slider("PPG window (seconds)", 5, 30, 20, 1)
    auto_refresh = st.toggle("Auto-refresh", value=True)
    auto_interval = st.slider("Refresh interval (s)", 1.0, 5.0, 1.5, 0.5)
    st.session_state["auto_refresh"] = auto_refresh
    st.session_state["auto_interval"] = float(auto_interval)
    if st.button("🔄 Refresh now", use_container_width=True):
        st.session_state["_manual_refresh_ts"] = time.time()
        try:
            st.rerun()
        except Exception:
            st.experimental_rerun()

# ------------- Data structures -------------
@dataclass
class TimeSeries:
    data: Deque[Tuple[int, float]]
    max_ms: int

    def append(self, ts_ms: int, value: float):
        self.data.append((ts_ms, value))
        self.trim(ts_ms)

    def trim(self, now_ms: int):
        cutoff = now_ms - self.max_ms
        while self.data and self.data[0][0] < cutoff:
            self.data.popleft()

    def to_df(self, start_ms: int = None) -> pd.DataFrame:
        if not self.data:
            return pd.DataFrame(columns=["ts", "value"])
        df = pd.DataFrame(self.data, columns=["ts_ms", "value"])
        if start_ms is not None:
            df = df[df["ts_ms"] >= start_ms]
        if df.empty:
            return pd.DataFrame(columns=["ts", "value"])
        df["ts"] = pd.to_datetime(df["ts_ms"], unit="ms")
        return df.drop(columns=["ts_ms"]).set_index("ts")

class LiveBuffers:
    def __init__(self):
        self.lock = threading.Lock()
        self.connected: bool = False
        self.last_topic: Optional[str] = None
        self.ppg: Dict[str, TimeSeries] = {}
        self.hr_bpm: Dict[str, TimeSeries] = {}
        self.rmssd: Dict[str, TimeSeries] = {}
        self.sdnn: Dict[str, TimeSeries] = {}
        self.pitch: Dict[str, TimeSeries] = {}
        self.slouch_since: Dict[str, TimeSeries] = {}
        self.last_break_ts: Optional[int] = None
        self._stop = False

    def ensure(self, m: Dict[str, TimeSeries], dev: str, window_ms: int):
        if dev not in m:
            m[dev] = TimeSeries(deque(), window_ms)


buffers = st.session_state.setdefault("buffers", LiveBuffers())

# ---------------- MQTT subscriber ----------------
class Subscriber(threading.Thread):
    def __init__(self, host: str, port: int, buffers: LiveBuffers):
        super().__init__(daemon=True)
        self.host, self.port, self.buffers = host, port, buffers
        self.client = mqtt.Client(
            client_id="dashboard_sub", protocol=mqtt.MQTTv311)
        self.client.on_connect = self.on_connect
        self.client.on_disconnect = self.on_disconnect
        self.client.on_message = self.on_message
        self.client.reconnect_delay_set(min_delay=1, max_delay=5)

    def on_connect(self, client, userdata, flags, rc):
        ok = (rc == 0)
        with self.buffers.lock:
            self.buffers.connected = ok
        if ok:
            client.subscribe("mbreak/+/sensors/ppg", qos=0)
            client.subscribe("mbreak/+/metrics/hrv", qos=0)
            client.subscribe("mbreak/+/metrics/posture", qos=0)
            client.subscribe("actuators/notify", qos=0)

    def on_disconnect(self, client, userdata, rc):
        with self.buffers.lock:
            self.buffers.connected = False

    def _append_hr(self, dev: str, ts_ms: int, value) -> None:
        try:
            hr = float(value)
            if not (20.0 <= hr <= 240.0):  # basic sanity
                return
        except Exception:
            return
        self.buffers.ensure(self.buffers.hr_bpm, dev, HRV_WINDOW_MS)
        self.buffers.hr_bpm[dev].append(ts_ms, hr)

    def _ppg(self, dev: str, d: dict, ts_ms: int):
        # waveform
        v = d.get("ir", d.get("red"))
        if v is not None:
            try:
                v = float(v)
            except Exception:
                v = None
        with self.buffers.lock:
            if v is not None:
                self.buffers.ensure(self.buffers.ppg, dev,
                                    int(ppg_secs * 1000))
                self.buffers.ppg[dev].max_ms = int(ppg_secs * 1000)
                self.buffers.ppg[dev].append(ts_ms, v)
            # accept avg BPM directly from PPG messages (various keys)
            # accept avg BPM directly from PPG messages (various keys)
            # hr_bpm last as fallback
            for k in ("hr_bpm_avg", "avg_bpm", "beatAvg", "avgBPM", "bpm_avg", "AvgBPM", "hr_bpm"):
                if k in d:
                    self._append_hr(dev, ts_ms, d[k])
                    break

    def _hrv(self, dev: str, d: dict, ts_ms: int):
        with self.buffers.lock:
            if "hr_bpm" in d:
                self._append_hr(dev, ts_ms, d["hr_bpm"])
            if d.get("rmssd_ms") is not None:
                self.buffers.ensure(self.buffers.rmssd, dev, HRV_WINDOW_MS)
                try:
                    self.buffers.rmssd[dev].append(ts_ms, float(d["rmssd_ms"]))
                except Exception:
                    pass
            if d.get("sdnn_ms") is not None:
                self.buffers.ensure(self.buffers.sdnn, dev, HRV_WINDOW_MS)
                try:
                    self.buffers.sdnn[dev].append(ts_ms, float(d["sdnn_ms"]))
                except Exception:
                    pass

    def _posture(self, dev: str, d: dict, ts_ms: int):
        pitch = d.get("pitch_deg")
        since_s = d.get("since_s", 0)
        try:
            pitch = float(pitch)
        except Exception:
            return
        with self.buffers.lock:
            self.buffers.ensure(self.buffers.pitch, dev, POSTURE_WINDOW_MS)
            self.buffers.pitch[dev].append(ts_ms, pitch)
            self.buffers.ensure(self.buffers.slouch_since,
                                dev, POSTURE_WINDOW_MS)
            self.buffers.slouch_since[dev].append(ts_ms, float(since_s))

    def on_message(self, client, userdata, msg):
        try:
            d = json.loads(msg.payload.decode("utf-8"))
        except Exception:
            return
        parts = msg.topic.split("/")
        dev = parts[1] if len(
            parts) >= 2 and parts[0] == "mbreak" else DEVICE_ID_DEFAULT
        ts_ms = int(d.get("ts") or d.get("ts_ms") or int(time.time() * 1000))
        with self.buffers.lock:
            self.buffers.last_topic = msg.topic
        if msg.topic.endswith("/sensors/ppg"):
            self._ppg(dev, d, ts_ms)
        elif msg.topic.endswith("/metrics/hrv"):
            self._hrv(dev, d, ts_ms)
        elif msg.topic.endswith("/metrics/posture"):
            self._posture(dev, d, ts_ms)
        elif msg.topic == "actuators/notify":
            with self.buffers.lock:
                self.buffers.last_break_ts = ts_ms

    def run(self):
        while not self.buffers._stop:
            try:
                self.client.connect(self.host, self.port, keepalive=60)
                self.client.loop_forever(retry_first_connection=True)
            except Exception:
                time.sleep(2)


# start once
if "sub_thread" not in st.session_state:
    st.session_state.sub_thread = Subscriber(MQTT_HOST, MQTT_PORT, buffers)
    st.session_state.sub_thread.start()

# ---------------- UI helpers ----------------
def load_baseline_rmssd(dev: str) -> Optional[float]:
    try:
        if BASELINE_PATH.exists():
            data = json.loads(BASELINE_PATH.read_text())
            if data.get("rmssd_ms") is not None:
                return float(data["rmssd_ms"])
    except Exception:
        pass
    return None

def df_clip_time(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df
    now = int(time.time() * 1000)
    if time_filter == "Last 10 min":
        start = now - 10 * 60 * 1000
        return df[df.index >= pd.to_datetime(start, unit="ms")]
    ts0 = pd.Timestamp.now().normalize()
    return df[df.index >= ts0]

def plot_line(df: pd.DataFrame, title: str, ylabel: str = "", height: int = 220):
    if df is None or df.empty:
        st.info(f"Waiting for {title.lower()}…")
        return
    fig, ax = plt.subplots(figsize=(6.5, max(2.0, height / 120)))
    ax.plot(df.index, df["value"])
    ax.set_title(title)
    ax.set_ylabel(ylabel)
    ax.grid(True, alpha=0.25)
    fig.autofmt_xdate()
    st.pyplot(fig, clear_figure=True)

def badge(label: str, ok: bool, color_ok="#10B981", color_bad="#EF4444"):
    color = color_ok if ok else color_bad
    st.markdown(
        f'<span style="background:{color};color:white;padding:4px 10px;border-radius:999px;font-size:0.9rem;">{label}</span>',
        unsafe_allow_html=True
    )


# ---------------- Live mode ----------------
if mode == "Live":
    with buffers.lock:
        connected = buffers.connected
        last_topic = buffers.last_topic
    st.caption(
        f"Broker: {MQTT_HOST}:{MQTT_PORT} — {'🟢 Connected' if connected else '🔴 Disconnected'}")

    # badges
    col_a, col_b, col_c, col_d = st.columns([1, 1, 1, 1])
    baseline = load_baseline_rmssd(device_id)
    low_hrv = False
    slouch_active = False
    break_recent = False

    with buffers.lock:
        rm = buffers.rmssd.get(device_id)
        if rm and rm.data:
            rm_df = rm.to_df()
            if not rm_df.empty and baseline:
                low_hrv = rm_df["value"].iloc[-1] < 0.8 * baseline
        ss = buffers.slouch_since.get(device_id)
        if ss and ss.data:
            ss_df = ss.to_df()
            if not ss_df.empty:
                slouch_active = ss_df["value"].iloc[-1] >= 300
        if buffers.last_break_ts:
            break_recent = (int(time.time() * 1000) -
                            buffers.last_break_ts) <= 120_000

    with col_a:
        badge("Slouch detected" if slouch_active else "Good posture", not slouch_active)
    with col_b:
        badge("Low HRV" if low_hrv else "HRV OK", not low_hrv)
    with col_c:
        badge("Break sent" if break_recent else "No recent break", break_recent, color_ok="#3B82F6", color_bad="#6B7280")
    with col_d:
        st.metric("Baseline RMSSD (ms)", f"{baseline:.1f}" if baseline else "—")

    # plots
    c1, c2 = st.columns([2, 1])
    with c1:
        st.subheader("PPG waveform (last 10–20 s)")
        with buffers.lock:
            ppg = buffers.ppg.get(device_id)
            df_ppg = ppg.to_df() if ppg else pd.DataFrame(
                columns=["ts", "value"])
        plot_line(df_ppg, "PPG waveform", ylabel="raw")

    with c2:
        st.subheader("Heart rate (BPM)")
        with buffers.lock:
            hr = buffers.hr_bpm.get(device_id)
            df_hr = hr.to_df() if hr else pd.DataFrame(columns=["ts", "value"])
        df_hr_c = df_clip_time(df_hr)
        # Finger hint if no recent BPM
        hint = False
        if df_hr_c.empty:
            hint = True
        else:
            last_ts = int(df_hr_c.index[-1].timestamp() * 1000)
            if int(time.time() * 1000) - last_ts > FINGER_HINT_STALE_MS:
                hint = True
        if hint:
            st.warning("Place finger to get values")
        else:
            plot_line(df_hr_c, "Heart rate (BPM)", ylabel="bpm")

    c3, c4 = st.columns([1, 1])
    with c3:
        st.subheader("RMSSD (ms)")
        with buffers.lock:
            rm = buffers.rmssd.get(device_id)
            df_rm = rm.to_df() if rm else pd.DataFrame(columns=["ts", "value"])
        plot_line(df_clip_time(df_rm), "RMSSD (ms)", ylabel="ms")

    with c4:
        st.subheader("Pitch angle (deg)")
        with buffers.lock:
            pt = buffers.pitch.get(device_id)
            df_pt = pt.to_df() if pt else pd.DataFrame(columns=["ts", "value"])
        plot_line(df_clip_time(df_pt), "Pitch angle (deg)", ylabel="deg")

    st.divider()
    st.caption(
        "Tips: If charts are empty, ensure workers are running and Arduino is publishing.")

else:
    st.info("Replay mode: drop a raw NDJSON PPG log.")
    uploaded = st.file_uploader("Upload NDJSON file", type=[
                                "log", "json", "jsonl", "txt"])
    if uploaded is not None:
        rows = []
        for line in uploaded:
            try:
                d = json.loads(line.decode("utf-8"))
                ts = int(d.get("ts_ms") or d.get("ts")
                         or int(time.time() * 1000))
                v = d.get("ir", d.get("red"))
                if v is None:
                    continue
                rows.append((ts, float(v)))
            except Exception:
                continue
        if not rows:
            st.error("No valid PPG samples found in file.")
        else:
            df = pd.DataFrame(rows, columns=["ts_ms", "value"])
            df["ts"] = pd.to_datetime(df["ts_ms"], unit="ms")
            df = df.set_index("ts").drop(columns=["ts_ms"])
            st.subheader("PPG waveform (file)")
            plot_line(df, "PPG waveform (file)", ylabel="raw", height=260)
            st.caption(f"{len(df)} samples loaded.")

# --------------- Footer + auto refresh ---------------
with buffers.lock:
    footer_topic = buffers.last_topic
st.caption("© Mindful Break — Streamlit dashboard. Live data updates ~1.5s.")
st.caption(f"Last MQTT topic: {footer_topic or '—'}")
if st.session_state.get("auto_refresh", True) and (mode == "Live"):
    time.sleep(st.session_state.get("auto_interval", 1.5))
    try:
        st.rerun()
    except Exception: st.experimental_rerun()