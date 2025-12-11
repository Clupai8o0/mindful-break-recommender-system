import json
import logging
import math
import os
import re
import signal
import time
from typing import Optional, Tuple

import paho.mqtt.client as mqtt

# --------------------------- Config (env-overridable) ---------------------------
MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))

# Subscribe to all device env topics by default; you can narrow if needed.
SUB_TOPIC = os.getenv("SUB_TOPIC", "mbreak/+/sensors/env")

# If set, forces publishing to this topic (otherwise we mirror the device id).
PUB_TOPIC_OVERRIDE = os.getenv("PUB_TOPIC", "").strip()

# Smoothing (EMA) for UI niceness; set alpha=0 to disable per-field.
EMA_ALPHA_TEMP = float(os.getenv("EMA_ALPHA_TEMP", "0.2"))
EMA_ALPHA_RH = float(os.getenv("EMA_ALPHA_RH", "0.2"))
EMA_ALPHA_LUX = float(os.getenv("EMA_ALPHA_LUX", "0.2"))

# Publish throttling to avoid chatty updates when source is high rate.
PUBLISH_EVERY_S = int(os.getenv("PUBLISH_EVERY_S", "5"))

# Sanity bounds (discard if outside)
TEMP_C_MIN, TEMP_C_MAX = float(os.getenv("TEMP_C_MIN", "5.0")), float(
    os.getenv("TEMP_C_MAX", "45.0"))
RH_MIN, RH_MAX = float(os.getenv("RH_MIN", "0.0")), float(
    os.getenv("RH_MAX", "100.0"))
LUX_MIN, LUX_MAX = float(os.getenv("LUX_MIN", "0.0")), float(
    os.getenv("LUX_MAX", "20000.0"))

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()

# ------------------------------ Logging ----------------------------------------
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s | %(levelname)s | %(message)s",
)
log = logging.getLogger("env_worker")

# ------------------------------ Utils ------------------------------------------
def now_ms() -> int:
    return int(time.time() * 1000)

def ema_update(prev: Optional[float], x: Optional[float], alpha: float) -> Optional[float]:
    if x is None:
        return prev
    if alpha <= 0.0:
        return x
    if prev is None:
        return x
    return prev + alpha * (x - prev)

def clamp_bounds(x: Optional[float], lo: float, hi: float) -> Optional[float]:
    if x is None:
        return None
    if not math.isfinite(x):
        return None
    if x < lo or x > hi:
        return None
    return x

def parse_env_payload(payload: bytes) -> Tuple[Optional[float], Optional[float], Optional[float], Optional[int]]:
    try:
        d = json.loads(payload.decode("utf-8"))
    except Exception as e:
        log.debug("JSON decode failed: %s", e)
        return None, None, None, None

    # Temperature (°C)
    t = d.get("temp_c", d.get("temperature_c"))
    t = float(t) if t is not None else None

    # Relative Humidity (%)
    rh = d.get("rh", d.get("humidity"))
    rh = float(rh) if rh is not None else None

    # Light proxy (unitless or lux)
    lux = d.get("lux_proxy", d.get("lux"))
    lux = float(lux) if lux is not None else None

    ts_ms = d.get("ts_ms")
    ts_ms = int(ts_ms) if isinstance(ts_ms, (int, float)) else None

    return t, rh, lux, ts_ms

def celsius_to_kelvin(c: float) -> float:
    return c + 273.15

def dew_point_c(temp_c: float, rh: float) -> float:
    a, b = 17.62, 243.12
    gamma = (a * temp_c) / (b + temp_c) + math.log(max(1e-6, rh / 100.0))
    return (b * gamma) / (a - gamma)

def absolute_humidity_gm3(temp_c: float, rh: float) -> float:
    # Saturation vapor pressure (hPa) via Tetens
    es = 6.112 * math.exp((17.67 * temp_c) / (temp_c + 243.5))
    e = rh / 100.0 * es
    # 2.1674*g/kg * e(hPa) / T(K)
    ah = 2.1674 * e / celsius_to_kelvin(temp_c)
    return ah * 1000.0  # g/m^3

def heat_index_c(temp_c: float, rh: float) -> float:
    # convert to Fahrenheit for equation
    tF = temp_c * 9 / 5 + 32
    R = rh
    HI_F = (
        -42.379 +
        2.04901523 * tF +
        10.14333127 * R +
        -0.22475541 * tF * R +
        -6.83783e-3 * tF * tF +
        -5.481717e-2 * R * R +
        1.22874e-3 * tF * tF * R +
        8.5282e-4 * tF * R * R +
        -1.99e-6 * tF * tF * R * R
    )
    # Convert back to °C
    return (HI_F - 32) * 5 / 9

def extract_device_id(topic: str) -> Optional[str]:
    """
    Expect 'mbreak/<device_id>/sensors/env'
    """
    parts = topic.split("/")
    if len(parts) >= 4 and parts[0] == "mbreak" and parts[2] == "sensors":
        return parts[1]
    return None

# ------------------------------ Worker ------------------------------------------
class EnvWorker:
    def __init__(self):
        # paho v2 API if available
        try:
            from paho.mqtt.client import CallbackAPIVersion
            self.client = mqtt.Client(
                CallbackAPIVersion.VERSION2, client_id="env_worker")
        except Exception:
            self.client = mqtt.Client(client_id="env_worker")

        self.client.enable_logger(log)
        self.client.on_connect = self.on_connect
        self.client.on_message = self.on_message
        self.client.on_disconnect = self.on_disconnect

        # Last Will (offline marker)
        self.client.will_set(
            "status/env_worker", json.dumps({"ts": now_ms(), "online": False}), qos=0, retain=False)

        # EMA state
        self.t_ema: Optional[float] = None
        self.rh_ema: Optional[float] = None
        self.lux_ema: Optional[float] = None

        self.last_pub_ms = 0
        self.latest_payload = None  # cache last good reading + topic for throttled publishes

    # MQTT callbacks
    def on_connect(self, client, userdata, flags, reason_code, properties=None):
        if reason_code == 0:
            log.info("Connected to MQTT %s:%d", MQTT_HOST, MQTT_PORT)
            client.subscribe(SUB_TOPIC, qos=0)
            log.info("Subscribed to %s", SUB_TOPIC)
            client.publish(
                "status/env_worker", json.dumps({"ts": now_ms(), "online": True}), qos=0, retain=False)
        else:
            log.error("MQTT connect failed: rc=%s", str(reason_code))

    def on_disconnect(self, client, userdata, reason_code, properties=None):
        log.warning("Disconnected from MQTT: rc=%s", str(reason_code))

    def on_message(self, client, userdata, msg):
        temp_c, rh, lux, ts_ms = parse_env_payload(msg.payload)

        # Bounds filter (silently drop absurd values)
        temp_c = clamp_bounds(temp_c, TEMP_C_MIN, TEMP_C_MAX)
        rh = clamp_bounds(rh, RH_MIN, RH_MAX)
        lux = clamp_bounds(lux, LUX_MIN, LUX_MAX)

        if all(v is None for v in (temp_c, rh, lux)):
            return

        # EMAs
        self.t_ema = ema_update(
            self.t_ema, temp_c, EMA_ALPHA_TEMP) if temp_c is not None else self.t_ema
        self.rh_ema = ema_update(
            self.rh_ema, rh, EMA_ALPHA_RH) if rh is not None else self.rh_ema
        self.lux_ema = ema_update(
            self.lux_ema, lux, EMA_ALPHA_LUX) if lux is not None else self.lux_ema

        # Derived metrics (only if we have temp+rh)
        dew_c = abs_h = hi_c = None
        if temp_c is not None and rh is not None:
            try:
                dew_c = dew_point_c(temp_c, rh)
                abs_h = absolute_humidity_gm3(temp_c, rh)
                hi_c = heat_index_c(temp_c, rh)
            except Exception:
                pass

        out = {
            "ts": now_ms(),
            "temp_c": round(temp_c, 2) if temp_c is not None else None,
            "rh": round(rh, 1) if rh is not None else None,
            "lux_proxy": round(lux, 1) if lux is not None else None,
            "temp_c_ema": round(self.t_ema, 2) if self.t_ema is not None else None,
            "rh_ema": round(self.rh_ema, 1) if self.rh_ema is not None else None,
            "lux_ema": round(self.lux_ema, 1) if self.lux_ema is not None else None,
            "dewpoint_c": round(dew_c, 2) if dew_c is not None else None,
            "abs_humidity_gm3": round(abs_h, 2) if abs_h is not None else None,
            "heat_index_c": round(hi_c, 2) if hi_c is not None else None,
        }

        self.latest_payload = (msg.topic, out)
        self.maybe_publish(client)

    def maybe_publish(self, client):
        if not self.latest_payload:
            return
        now = now_ms()
        if now - self.last_pub_ms < PUBLISH_EVERY_S * 1000:
            return

        in_topic, payload = self.latest_payload

        # Determine publish topic
        if PUB_TOPIC_OVERRIDE:
            pub_topic = PUB_TOPIC_OVERRIDE
        else:
            dev = extract_device_id(in_topic)
            pub_topic = f"mbreak/{dev}/metrics/env" if dev else "metrics/env"

        client.publish(pub_topic, json.dumps(payload), qos=0, retain=False)
        self.last_pub_ms = now
        log.debug("PUB %s %s", pub_topic, payload)

    # Run loop
    def run(self):
        self.client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
        self.client.loop_start()
        try:
            while True:
                # Time-based throttle even if no new messages (optional)
                if self.latest_payload:
                    self.maybe_publish(self.client)
                time.sleep(0.2)
        except KeyboardInterrupt:
            pass
        finally:
            self.client.loop_stop()
            self.client.disconnect()


def main():
    log.info("Environment Worker starting | host=%s port=%d sub=%s pub=%s (override)",
             MQTT_HOST, MQTT_PORT, SUB_TOPIC, PUB_TOPIC_OVERRIDE or "<mirror device id>")
    w = EnvWorker()
    w.run()
    log.info("Environment Worker stopped")


if __name__ == "__main__":
    main()
