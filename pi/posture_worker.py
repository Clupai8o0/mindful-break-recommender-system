import json
import logging
import math
import os
import signal
import sys
import time
from dataclasses import dataclass
from typing import Optional, Tuple

import paho.mqtt.client as mqtt

# -------------------------- Configuration (env-overridable) --------------------------
MQTT_HOST = os.getenv("MQTT_HOST", "10.250.48.44")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
SUB_TOPIC = os.getenv("SUB_TOPIC", "mbreak/+/sensors/imu")
PUB_TOPIC = os.getenv("PUB_TOPIC", "").strip()  # empty => mirror device id

def extract_device_id(topic: str) -> str:
    parts = topic.split("/")
    if len(parts) >= 4 and parts[0] == "mbreak" and parts[2] == "sensors":
        return parts[1]
    return os.getenv("DEVICE_ID", "clupai")

# Complementary filter & smoothing
# weight on gyro integration (0.90–0.99 typical)
CF_ALPHA = float(os.getenv("CF_ALPHA", "0.98"))
# EMA smoothing factor for output pitch
EMA_ALPHA = float(os.getenv("EMA_ALPHA", "0.20"))

# Slouch rule
SLOUCH_DEG = float(os.getenv("SLOUCH_DEG", "30.0"))         # threshold in degrees
SLOUCH_SEC = float(os.getenv("SLOUCH_SEC", "300.0"))        # sustain time (seconds)

GYRO_AXIS = os.getenv("PITCH_GYRO_AXIS", "x").lower()

# dt clamps to avoid spikes when timestamps jump
DT_MIN = float(os.getenv("DT_MIN", "0.001"))            # 1 ms
DT_MAX = float(os.getenv("DT_MAX", "0.5"))              # 500 ms

LOG_LEVEL = os.getenv("LOG_LEVEL", "DEBUG").upper()

# ------------------------------- Logging setup --------------------------------------
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s | %(levelname)s | %(message)s",
)
log = logging.getLogger("posture_worker")

# --------------------------------- Utilities ----------------------------------------
RAD2DEG = 180.0 / math.pi

def now_ms() -> int:
    return int(time.time() * 1000)

def clamp(v: float, lo: float, hi: float) -> float:
    return lo if v < lo else hi if v > hi else v

def parse_imu_payload(payload: bytes) -> Optional[Tuple[float, float, float, float, float, float, Optional[int]]]:
    try:
        d = json.loads(payload.decode("utf-8"))
    except Exception as e:
        log.warning("JSON decode failed: %s", e)
        return None

    # Schema 1: nested objects
    if "accel_ms2" in d and "gyro_dps" in d:
        a = d["accel_ms2"]
        g = d["gyro_dps"]
        ax = float(a.get("x", 0.0))
        ay = float(a.get("y", 0.0))
        az = float(a.get("z", 0.0))
        gx = float(g.get("x", 0.0))
        gy = float(g.get("y", 0.0))
        gz = float(g.get("z", 0.0))
        ts = d.get("ts_ms")
        ts = int(ts) if isinstance(ts, (int, float)) else None
        return ax, ay, az, gx, gy, gz, ts

    # Schema 2: flat fields
    required = ["ax", "ay", "az", "gx", "gy", "gz"]
    if all(k in d for k in required):
        ax = float(d["ax"])
        ay = float(d["ay"])
        az = float(d["az"])
        gx = float(d["gx"])
        gy = float(d["gy"])
        gz = float(d["gz"])
        ts = d.get("ts_ms")
        ts = int(ts) if isinstance(ts, (int, float)) else None
        return ax, ay, az, gx, gy, gz, ts

    log.warning("Unexpected IMU schema: %s", d.keys())
    return None

def accel_pitch_deg(ax: float, ay: float, az: float) -> float:
    denom = math.sqrt(ay * ay + az * az)
    return math.atan2(ax, denom) * RAD2DEG

def pick_gyro_rate(gx: float, gy: float, gz: float) -> float:
    if GYRO_AXIS == "y":
        return gy
    if GYRO_AXIS == "z":
        return gz
    # default
    return gx

# ------------------------------- Filter State ---------------------------------------
@dataclass
class PoseFilter:
    pitch_deg: Optional[float] = None       # filtered pitch (deg)
    ema_pitch: Optional[float] = None       # EMA-smoothed pitch (deg)
    # last sensor timestamp (ms), if provided
    last_sensor_ts_ms: Optional[int] = None
    last_server_ts_ms: Optional[int] = None  # fallback timestamp (ms)

    # Slouch state
    # when pitch first exceeded threshold (candidate slouch)
    above_since_ms: Optional[int] = None
    slouch_active: bool = False
    # when slouch became active (exceeded sustain time)
    slouch_start_ms: Optional[int] = None

    def update(self, ax: float, ay: float, az: float, gx: float, gy: float, gz: float, ts_ms: Optional[int]) -> Tuple[float, bool, int]:
        server_ts = now_ms()
        dt = None

        # Prefer sensor timestamp for dt if available; else fall back to server time deltas
        if ts_ms is not None and self.last_sensor_ts_ms is not None:
            dt = (ts_ms - self.last_sensor_ts_ms) / 1000.0
        elif self.last_server_ts_ms is not None:
            dt = (server_ts - self.last_server_ts_ms) / 1000.0

        # First estimate from accelerometer
        pitch_acc = accel_pitch_deg(ax, ay, az)

        if self.pitch_deg is None:
            # Initialize with accel estimate (no drift / stable at rest)
            self.pitch_deg = pitch_acc
        else:
            if dt is None:
                # If we don't know dt yet, rely on accel only this sample
                self.pitch_deg = pitch_acc
            else:
                dt = clamp(dt, DT_MIN, DT_MAX)
                # Gyro integration (deg)
                gyro_rate = pick_gyro_rate(gx, gy, gz)  # deg/s
                pitch_gyro = self.pitch_deg + gyro_rate * dt
                # Complementary filter
                self.pitch_deg = CF_ALPHA * pitch_gyro + \
                    (1.0 - CF_ALPHA) * pitch_acc

        # EMA smoothing
        if self.ema_pitch is None:
            self.ema_pitch = self.pitch_deg
        else:
            self.ema_pitch = EMA_ALPHA * self.pitch_deg + \
                (1.0 - EMA_ALPHA) * self.ema_pitch

        # Slouch rule: pitch > SLOUCH_DEG for >= SLOUCH_SEC
        pitch = float(self.ema_pitch)
        if pitch > SLOUCH_DEG:
            if self.above_since_ms is None:
                self.above_since_ms = server_ts
            # Activate slouch after sustain time
            if not self.slouch_active and (server_ts - self.above_since_ms) >= int(SLOUCH_SEC * 1000):
                self.slouch_active = True
                self.slouch_start_ms = self.above_since_ms
        else:
            # Drop below threshold resets state
            self.above_since_ms = None
            self.slouch_active = False
            self.slouch_start_ms = None

        since_s = 0
        if self.slouch_active and self.slouch_start_ms is not None:
            since_s = max(0, int((server_ts - self.slouch_start_ms) / 1000))

        # Book-keeping timestamps
        if ts_ms is not None:
            self.last_sensor_ts_ms = ts_ms
        self.last_server_ts_ms = server_ts

        return pitch, self.slouch_active, since_s

# --------------------------------- MQTT Client --------------------------------------
class PostureWorker:
    def __init__(self):
        try:
            from paho.mqtt.client import CallbackAPIVersion
            self.client = mqtt.Client(
                CallbackAPIVersion.VERSION2, client_id="posture_worker")
        except Exception:
            self.client = mqtt.Client(client_id="posture_worker")

        self.client.enable_logger(log)
        self.client.on_connect = self.on_connect
        self.client.on_message = self.on_message
        self.client.on_disconnect = self.on_disconnect

        self.client.will_set(topic="status/posture_worker", payload=json.dumps(
            {"ts": now_ms(), "online": False}), qos=0, retain=False)

        self.filter = PoseFilter()
        self._should_stop = False

    # ---- MQTT callbacks ----
    def on_connect(self, client, userdata, flags, reason_code, properties=None):
        if reason_code == 0:
            log.info("Connected to MQTT %s:%d", MQTT_HOST, MQTT_PORT)
            client.subscribe(SUB_TOPIC, qos=0)
            log.info("Subscribed to %s", SUB_TOPIC)
            # Mark online
            client.publish("status/posture_worker", json.dumps({"ts": now_ms(), "online": True}), qos=0, retain=False)
        else:
            log.error("MQTT connect failed: rc=%s", str(reason_code))

    def on_disconnect(self, client, userdata, reason_code, properties=None):
        log.warning("Disconnected from MQTT: rc=%s", str(reason_code))

    def on_message(self, client, userdata, msg):
        parsed = parse_imu_payload(msg.payload)
        if not parsed:
            return
        ax, ay, az, gx, gy, gz, ts = parsed

        dev = extract_device_id(msg.topic)
        pub_topic = PUB_TOPIC or f"mbreak/{dev}/metrics/posture"

        pitch_deg, slouch, since_s = self.filter.update(ax, ay, az, gx, gy, gz, ts)

        out = {
            "ts": now_ms(),
            "pitch_deg": round(pitch_deg, 2),
            "slouch": bool(slouch),
            "since_s": int(since_s),
        }
        client.publish(pub_topic, json.dumps(out), qos=0, retain=False)
        log.debug("PUB %s %s", pub_topic, out)

        # Extra debug stream so you can inspect raw values and dt path
        dbg = {
            "ts": now_ms(),
            "ax": round(ax, 4), "ay": round(ay, 4), "az": round(az, 4),
            "gx": round(gx, 4), "gy": round(gy, 4), "gz": round(gz, 4),
            "pitch_deg": round(self.filter.pitch_deg or pitch_deg, 3),
            "ema_pitch": round(self.filter.ema_pitch or pitch_deg, 3),
            "above_since_ms": self.filter.above_since_ms or 0,
            "slouch_active": self.filter.slouch_active,
        }
        client.publish(f"mbreak/{dev}/metrics/posture_debug", json.dumps(dbg), qos=0, retain=False)

    # ---- lifecycle ----
    def run(self):
        self.client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
        self.client.loop_start()
        try:
            while not self._should_stop:
                time.sleep(0.1)
        finally:
            self.client.loop_stop()
            self.client.disconnect()

    def stop(self, *_):
        self._should_stop = True

# --------------------------------- Entrypoint ---------------------------------------
def main():
    log.info("Posture Worker starting | host=%s port=%d sub=%s pub=%s cf_alpha=%.3f ema_alpha=%.3f thr=%.1f deg for %.0f s (gyro_axis=%s)",
             MQTT_HOST, MQTT_PORT, SUB_TOPIC, PUB_TOPIC, CF_ALPHA, EMA_ALPHA, SLOUCH_DEG, SLOUCH_SEC, GYRO_AXIS)
    worker = PostureWorker()
    signal.signal(signal.SIGINT, worker.stop)
    signal.signal(signal.SIGTERM, worker.stop)
    worker.run()
    log.info("Posture Worker stopped")


if __name__ == "__main__":
    # Quick sanity on GYRO_AXIS
    if GYRO_AXIS not in ("x", "y", "z"):
        log.error("Invalid PITCH_GYRO_AXIS=%r (use x|y|z)", GYRO_AXIS)
        sys.exit(2)
    main()
