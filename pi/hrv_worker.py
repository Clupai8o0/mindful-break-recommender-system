from __future__ import annotations
import json, logging, math, os, statistics, time
from collections import deque
from typing import Deque, List, Optional, Tuple
import paho.mqtt.client as mqtt

# ------------------- Config -------------------
MQTT_HOST = os.getenv("MQTT_HOST", "127.0.0.1")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
SUB_TOPIC = os.getenv("SUB_TOPIC", "mbreak/+/sensors/ppg")
PUB_TOPIC = os.getenv("PUB_TOPIC", "").strip()

MIN_IBI_MS   = int(os.getenv("MIN_IBI_MS", "250"))     # ~240 bpm max
DELTA_MIN    = float(os.getenv("DELTA_MIN", "1.0"))    # slope guard
WINDOW_S     = int(os.getenv("WINDOW_S", "60"))
PUBLISH_EVERY_S = int(os.getenv("PUBLISH_EVERY_S", "5"))
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s | %(levelname)s | %(message)s",
)
log = logging.getLogger("hrv_worker")

# ------------------- Helpers -------------------
def now_ms() -> int:
    return int(time.time() * 1000)

def extract_device_id(topic: str, default: str = "device") -> str:
    parts = topic.split("/")
    if len(parts) >= 3 and parts[0] == "mbreak":
        return parts[1]
    return default

def metrics_from_intervals(nn: List[int]) -> Tuple[Optional[float], Optional[float], Optional[float]]:
    if len(nn) < 2:
        return (None, None, None)
    avnn = statistics.fmean(nn)
    sdnn = statistics.pstdev(nn)
    diffs = [nn[i] - nn[i - 1] for i in range(1, len(nn))]
    rmssd = math.sqrt(statistics.fmean([d * d for d in diffs])) if diffs else 0.0
    return (avnn, sdnn, rmssd)

# ---------------- Rolling window ----------------
class BeatWindow:
    def __init__(self, window_s: int):
        self.win_ms = window_s * 1000
        self.ts: Deque[int] = deque()
    def add(self, t: int) -> None:
        self.ts.append(t); self.trim(t)
    def trim(self, now_t: int) -> None:
        cutoff = now_t - self.win_ms
        while self.ts and self.ts[0] < cutoff:
            self.ts.popleft()
    def intervals(self) -> List[int]:
        if len(self.ts) < 2: return []
        return [self.ts[i] - self.ts[i - 1] for i in range(1, len(self.ts))]
    def n_beats(self) -> int:
        return len(self.ts)
    def window_seconds_effective(self) -> int:
        if len(self.ts) < 2: return 0
        return int((self.ts[-1] - self.ts[0]) / 1000)

# ---------------- Peak detector -----------------
class SimplePeakDetector:
    def __init__(self, min_ibi_ms: int = MIN_IBI_MS, delta_min: float = DELTA_MIN):
        self.min_ibi_ms = min_ibi_ms
        self.delta_min = delta_min
        self.prev_val: Optional[float] = None
        self.prev_ts: Optional[int] = None
        self.prev_sgn: int = 0
        self.last_peak_ts: Optional[int] = None
    def _sgn(self, dv: float) -> int:
        if dv > self.delta_min: return 1
        if dv < -self.delta_min: return -1
        return 0
    def update(self, ts_ms: int, val: float) -> Optional[int]:
        if self.prev_val is None:
            self.prev_val, self.prev_ts = val, ts_ms
            return None
        dv = val - self.prev_val
        sgn = self._sgn(dv)
        peak_ts = None
        if self.prev_sgn > 0 and sgn <= 0:
            if self.last_peak_ts is None or (self.prev_ts - self.last_peak_ts) >= self.min_ibi_ms:
                peak_ts = self.prev_ts
                self.last_peak_ts = peak_ts
        self.prev_val, self.prev_ts, self.prev_sgn = val, ts_ms, sgn
        return peak_ts

# -------------------- Worker --------------------
class HRVWorker:
    def __init__(self):
        self.client = mqtt.Client(client_id="hrv_worker_raw", protocol=mqtt.MQTTv311)
        self.client.on_connect = self.on_connect
        self.client.on_message = self.on_message
        self.client.reconnect_delay_set(min_delay=1, max_delay=5)

        self.detector = SimplePeakDetector(MIN_IBI_MS, DELTA_MIN)
        self.beats = BeatWindow(WINDOW_S)
        self.last_pub_ms = 0

        self.last_hr_bpm: Optional[float] = None
        self.last_dev: str = "device"

    # ---- MQTT ----
    def on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            log.info("Connected to MQTT %s:%d", MQTT_HOST, MQTT_PORT)
            client.subscribe(SUB_TOPIC, qos=0)
            log.info("Subscribed: %s", SUB_TOPIC)
        else:
            log.error("MQTT connect failed rc=%s", rc)

    def _extract_avg_bpm(self, d: dict) -> Optional[float]:
        preferred_keys = [
            "hr_bpm_avg",   # Arduino field
            "avg_bpm",
            "beatAvg",
            "avgBPM",
            "bpm_avg",
            "AvgBPM",
        ]
        for k in preferred_keys:
            if k in d:
                try:
                    val = float(d[k])
                    if 20.0 <= val <= 240.0:
                        return val
                except Exception:
                    pass

        # Fallback to instantaneous bpm if present in PPG payload
        if "hr_bpm" in d:
            try:
                val = float(d["hr_bpm"])
                if 20.0 <= val <= 240.0:
                    return val
            except Exception:
                pass

        return None


    def on_message(self, client, userdata, msg):
        dev = extract_device_id(msg.topic, self.last_dev)
        self.last_dev = dev

        try:
            d = json.loads(msg.payload.decode("utf-8"))
        except Exception:
            return

        ts = int(d.get("ts_ms") or now_ms())

        # 1) If Arduino gives us average BPM, forward it immediately
        avg_bpm = self._extract_avg_bpm(d)
        if avg_bpm is not None:
            self.last_hr_bpm = avg_bpm
            self._publish_metrics(dev, ts_now=ts, immediate=True)

        # 2) Keep raw peak detection for HRV metrics (rmssd/sdnn/avnn)
        v_raw = d.get("ir", d.get("red"))
        if v_raw is None:
            return
        try:
            v = float(v_raw)
        except Exception:
            return

        peak_ts = self.detector.update(ts, v)
        if peak_ts is not None:
            if self.beats.n_beats() > 0:
                ibi = peak_ts - self.beats.ts[-1]
                if ibi > 0:
                    # optional instantaneous HR (kept separate from avg BPM)
                    inst_hr = 60000.0 / ibi
                    self._publish_debug(dev, {"ts": peak_ts, "event": "beat", "ibi_ms": ibi, "hr_bpm": round(inst_hr, 2)})
            self.beats.add(peak_ts)

        # Periodic summary (so rmssd/sdnn update even if BPM unchanged)
        if (ts - self.last_pub_ms) >= PUBLISH_EVERY_S * 1000:
            self._publish_metrics(dev, ts_now=ts, immediate=False)

    # ---- Publish ----
    def _publish_metrics(self, dev: str, ts_now: int, immediate: bool):
        nn = self.beats.intervals()
        avnn, sdnn, rmssd = metrics_from_intervals(nn)
        topic = PUB_TOPIC or f"mbreak/{dev}/metrics/hrv"
        payload = {
            "ts": now_ms(),
            "hr_bpm": round(self.last_hr_bpm, 1) if self.last_hr_bpm is not None else None,
            "rmssd_ms": round(rmssd, 1) if rmssd is not None else None,
            "sdnn_ms": round(sdnn, 1) if sdnn is not None else None,
            "avnn_ms": round(avnn, 1) if avnn is not None else None,
            "n_beats": self.beats.n_beats(),
            "window_s": self.beats.window_seconds_effective(),
        }
        self.client.publish(topic, json.dumps(payload), qos=0, retain=False)
        self.last_pub_ms = ts_now

    def _publish_debug(self, dev: str, obj: dict):
        try:
            self.client.publish(f"mbreak/{dev}/metrics/hrv_debug", json.dumps(obj), qos=0, retain=False)
        except Exception:
            pass

    # ---- Run ----
    def run(self):
        while True:
            try:
                self.client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
                self.client.loop_forever(retry_first_connection=True)
            except Exception as e:
                log.error("MQTT loop error: %s", e)
                time.sleep(2)

if __name__ == "__main__":
    log.info("HRV Worker starting (host=%s port=%d sub=%s)", MQTT_HOST, MQTT_PORT, SUB_TOPIC)
    HRVWorker().run()