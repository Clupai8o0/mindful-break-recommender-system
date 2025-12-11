import json, logging, os, signal, time, uuid
from pathlib import Path
from typing import Dict, Optional, Tuple
from dataclasses import dataclass

import paho.mqtt.client as mqtt

# -------------------------- Configuration (testing) --------------------------
MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))

SUB_METRICS = "mbreak/+/metrics/#"
SUB_DECISIONS = "user/decision"
PUB_NOTIFY = "actuators/notify"

# Rule thresholds (short for testing)
SLOUCH_SECONDS = int(os.getenv("SLOUCH_SECONDS", "5"))        # 5s
RMSSD_DROP_FRAC = float(os.getenv("RMSSD_DROP_FRAC", "0.80")) # 80% of baseline
HRV_CONSEC_REQUIRED = int(os.getenv("HRV_CONSEC_REQUIRED", "1"))

# Cooldowns & postpone (short)
RULE_COOLDOWN_S = int(os.getenv("RULE_COOLDOWN_S", "1"))
DEFAULT_POSTPONE_S = int(os.getenv("DEFAULT_POSTPONE_S", "1"))

# Baseline learning (faster / looser)
BASELINE_PATH = Path("/home/pi/mindful-break/data/state/baseline.json")
BASELINE_ALPHA = 0.05
BASELINE_MIN_RMSSD = 5.0
BASELINE_MAX_RMSSD = 200.0
BASELINE_MIN_BEATS = 10
BASELINE_SAVE_EVERY_S = 30

# HR sanity bounds
HR_MIN, HR_MAX = 40.0, 160.0

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("recommender_test")

# ------------------------------- State Models ---------------------------------------
@dataclass
class PostureState:
    ts_ms: int = 0
    slouch: bool = False
    since_s: int = 0
    pitch_deg: float = 0.0

@dataclass
class HRVState:
    ts_ms: int = 0
    rmssd_ms: Optional[float] = None
    sdnn_ms: Optional[float] = None
    avnn_ms: Optional[float] = None
    hr_bpm: Optional[float] = None
    n_beats: int = 0
    window_s: int = 0
    below_cnt: int = 0

@dataclass
class RuleWindow:
    last_prompt_ts: int = 0
    active_notify_id: Optional[str] = None
    postpone_due_ts: Optional[int] = None

@dataclass
class Baseline:
    rmssd_ms: Optional[float] = None
    last_save_ts: int = 0
    def update_ema(self, x: float):
        if x is None or x <= 0: return
        if self.rmssd_ms is None:
            self.rmssd_ms = float(x)
        else:
            self.rmssd_ms = (1-BASELINE_ALPHA)*self.rmssd_ms + BASELINE_ALPHA*float(x)

# ------------------------------ Utilities -------------------------------------------
def now_ms() -> int: return int(time.time()*1000)
def device_id_from_topic(topic: str) -> str:
    p=topic.split("/")
    return p[1] if len(p)>=3 and p[0]=="mbreak" else "unknown"

# ------------------------------ Recommender -----------------------------------------
class Recommender:
    def __init__(self):
        self.client = mqtt.Client(client_id="recommender_test", protocol=mqtt.MQTTv311)
        self.client.on_connect = self.on_connect
        self.client.on_message = self.on_message
        self.client.on_disconnect = self.on_disconnect

        self.posture: Dict[str,PostureState] = {}
        self.hrv: Dict[str,HRVState] = {}
        self.rules: Dict[Tuple[str,str],RuleWindow] = {}
        self.baseline: Dict[str,Baseline] = {}

    # MQTT
    def on_connect(self, client, userdata, flags, rc, properties=None):
        log.info("Connected to MQTT %s:%d", MQTT_HOST, MQTT_PORT)
        client.subscribe(SUB_METRICS)
        client.subscribe(SUB_DECISIONS)
    def on_disconnect(self, client, userdata, rc, properties=None):
        log.warning("Disconnected from MQTT rc=%s", rc)

    def on_message(self, client, userdata, msg):
        if msg.topic==SUB_DECISIONS or msg.topic.endswith("/user/decision"): return
        if "/metrics/posture" in msg.topic: self.handle_posture(msg.topic, msg.payload)
        elif "/metrics/hrv" in msg.topic: self.handle_hrv(msg.topic, msg.payload)

    # Handlers
    def handle_posture(self, topic,payload):
        dev=device_id_from_topic(topic)
        try: d=json.loads(payload.decode())
        except: return
        ps=self.posture.setdefault(dev,PostureState())
        ps.slouch=bool(d.get("slouch",False))
        ps.since_s=int(d.get("since_s",0))
        ps.pitch_deg=float(d.get("pitch_deg",0.0))
        self.eval_rule_slouch(dev)

    def handle_hrv(self,topic,payload):
        dev=device_id_from_topic(topic)
        try: d=json.loads(payload.decode())
        except: return
        hs=self.hrv.setdefault(dev,HRVState())
        hs.rmssd_ms=float(d.get("rmssd_ms")) if d.get("rmssd_ms") else None
        hs.hr_bpm=float(d.get("hr_bpm")) if d.get("hr_bpm") else None
        hs.n_beats=int(d.get("n_beats",0))
        self.update_baseline(dev)
        self.eval_rule_hrv(dev)

    # Rules
    def rule_window(self,dev,rule): return self.rules.setdefault((dev,rule),RuleWindow())
    def can_prompt(self,rw:RuleWindow)->bool:
        now=now_ms()
        if rw.active_notify_id: return False
        if rw.postpone_due_ts and now<rw.postpone_due_ts: return False
        if now-rw.last_prompt_ts< RULE_COOLDOWN_S*1000: return False
        return True
    def any_active(self,dev): return any(d==dev and rw.active_notify_id for (d,_),rw in self.rules.items())

    def eval_rule_slouch(self,dev):
        ps=self.posture.get(dev)
        if not ps or not ps.slouch or ps.since_s<SLOUCH_SECONDS: return
        rw=self.rule_window(dev,"slouch")
        if not self.can_prompt(rw) or self.any_active(dev): return
        rw.active_notify_id=self.emit_notify(dev,"Slouch detected","Try a 10s stretch?","stretch",10,"slouch")

    def eval_rule_hrv(self,dev):
        hs=self.hrv.get(dev); base=self.baseline.setdefault(dev,Baseline()).rmssd_ms
        if not hs or hs.rmssd_ms is None or base is None: return
        if hs.n_beats<BASELINE_MIN_BEATS or hs.hr_bpm is None or not(HR_MIN<=hs.hr_bpm<=HR_MAX):
            hs.below_cnt=0; return
        hs.below_cnt=hs.below_cnt+1 if hs.rmssd_ms<RMSSD_DROP_FRAC*base else 0
        if hs.below_cnt<HRV_CONSEC_REQUIRED: return
        rw=self.rule_window(dev,"hrv_low")
        if not self.can_prompt(rw) or self.any_active(dev): return
        rw.active_notify_id=self.emit_notify(dev,"Low HRV","30s mindful breathing?","breathing",30,"hrv_low")
        hs.below_cnt=0

    def update_baseline(self,dev):
        hs=self.hrv.get(dev); ps=self.posture.get(dev)
        if not hs or hs.rmssd_ms is None: return
        if hs.hr_bpm is None or not(HR_MIN<=hs.hr_bpm<=HR_MAX): return
        if hs.n_beats<BASELINE_MIN_BEATS or hs.rmssd_ms<BASELINE_MIN_RMSSD or hs.rmssd_ms>BASELINE_MAX_RMSSD: return
        if ps and ps.slouch: return
        b=self.baseline.setdefault(dev,Baseline())
        if b.rmssd_ms is None: log.info("Init baseline for %s at %.1f",dev,hs.rmssd_ms)
        b.update_ema(hs.rmssd_ms)

    # Notify
    def emit_notify(self,dev,title,body,recipe,dur,rule)->str:
        notify_id=uuid.uuid4().hex[:8]
        payload={"ts":now_ms(),"notify_id":notify_id,"device_id":dev,
                 "type":"break","title":title,"body":body,
                 "options":["Start","Postpone","Skip"],
                 "suggested_duration_s":dur,"recipe":recipe,"rule":rule,
                 "cooldown_s":RULE_COOLDOWN_S}
        self.client.publish(PUB_NOTIFY,json.dumps(payload))
        log.info("Notify -> %s | %s",rule,notify_id)
        return notify_id

    def run(self):
        self.client.connect(MQTT_HOST,MQTT_PORT,keepalive=30)
        self.client.loop_start()
        try:
            while True: time.sleep(0.1)
        except KeyboardInterrupt: pass
        finally: self.client.loop_stop(); self.client.disconnect()

# -------------------------------- Entrypoint ----------------------------------------
if __name__=="__main__":
    log.info("Recommender (testing) starting")
    Recommender().run()
