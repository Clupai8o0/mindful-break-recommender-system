import os, json, datetime
import paho.mqtt.client as mqtt

BROKER    = "localhost"
SUB_TOPIC = "mbreak/+/sensors/#"   # matches your sketch topics
LOG_DIR   = "/home/pi/mindful-break/data/raw"
os.makedirs(LOG_DIR, exist_ok=True)

def _bucket_for_topic(topic: str) -> str:
    # mbreak/<device_id>/sensors/{ppg|imu|env}
    parts = topic.split("/")
    if len(parts) >= 4 and parts[2] == "sensors":
        t = parts[3]
        if t in ("ppg","imu","env"):
            return t
    return "misc"

def on_message(client, userdata, msg):
    now_iso = datetime.datetime.now().isoformat(timespec="milliseconds")
    try:
        data = json.loads(msg.payload.decode("utf-8"))
    except Exception:
        data = {"raw": msg.payload.decode("utf-8", "replace")}
    data["server_ts"] = now_iso
    data["topic"] = msg.topic

    bucket = _bucket_for_topic(msg.topic)
    day    = datetime.date.today().strftime("%Y%m%d")
    path   = os.path.join(LOG_DIR, f"{bucket}_{day}.log")

    with open(path, "a", buffering=1) as f:
        f.write(json.dumps(data, ensure_ascii=False) + "\n")

def main():
    c = mqtt.Client()
    c.on_message = on_message
    c.connect(BROKER, 1883, 60)
    c.subscribe(SUB_TOPIC)
    c.loop_forever()

if __name__ == "__main__":
    main()
