import json
import logging
import os
import queue
import threading
import time
import webbrowser
from dataclasses import dataclass
from pathlib import Path
from typing import Optional, Dict, Any, Set

import tkinter as tk
from tkinter import ttk

import paho.mqtt.client as mqtt

# ---------------- Configuration (env-overridable) ----------------

MQTT_HOST = os.getenv("MQTT_HOST", "10.189.217.44")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
SUB_TOPIC = os.getenv("SUB_TOPIC", "actuators/notify")
PUB_TOPIC = os.getenv("PUB_TOPIC", "user/decision")

# Default postpone button duration (seconds)
DEFAULT_POSTPONE_S = int(os.getenv("DEFAULT_POSTPONE_S", "600"))  # 10 minutes

# Optional local/URL resources to open on Start by recipe
RECIPE_URL_STRETCH = os.getenv("RECIPE_URL_STRETCH", "https://www.mayoclinic.org/healthy-lifestyle/fitness/in-depth/stretching/art-20546848")
RECIPE_URL_BREATHING = os.getenv("RECIPE_URL_BREATHING", "https://www.healthline.com/health/copd/box-breathing")

# UI behavior
WINDOW_WIDTH = int(os.getenv("WINDOW_WIDTH", "380"))
WINDOW_TIMEOUT_SILENT_CLOSE = int(
    # auto-dismiss if no action
    os.getenv("WINDOW_TIMEOUT_SILENT_CLOSE", "45"))
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()

# ---------------------------------------------------------------

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s | %(levelname)s | %(message)s"
)
log = logging.getLogger("notifier")

@dataclass
class Intent:
    ts: int
    notify_id: str
    device_id: str
    title: str
    body: str
    options: list
    suggested_duration_s: int
    recipe: str
    rule: str
    raw: Dict[str, Any]

# ---------------- MQTT Client (background thread) ----------------
class MqttClient(threading.Thread):
    def __init__(self, host: str, port: int, sub_topic: str, inbox: "queue.Queue[Intent]"):
        super().__init__(daemon=True)
        self.host = host
        self.port = port
        self.sub_topic = sub_topic
        self.inbox = inbox
        self._stop = threading.Event()

        # paho v2 API if available to avoid deprecation warning
        try:
            from paho.mqtt.client import CallbackAPIVersion
            self.client = mqtt.Client(
                CallbackAPIVersion.VERSION2, client_id="windows_notifier")
        except Exception:
            self.client = mqtt.Client(client_id="windows_notifier")

        self.client.enable_logger(log)
        self.client.on_connect = self.on_connect
        self.client.on_message = self.on_message
        self.client.on_disconnect = self.on_disconnect

    def on_connect(self, client, userdata, flags, reason_code, properties=None):
        if reason_code == 0:
            log.info("MQTT connected %s:%d", self.host, self.port)
            client.subscribe(self.sub_topic, qos=0)
            log.info("Subscribed to %s", self.sub_topic)
        else:
            log.error("MQTT connect failed rc=%s", reason_code)

    def on_disconnect(self, client, userdata, reason_code, properties=None):
        log.warning("MQTT disconnected rc=%s", reason_code)

    def on_message(self, client, userdata, msg):
        try:
            d = json.loads(msg.payload.decode("utf-8"))
        except Exception as e:
            log.warning("Bad JSON on %s: %s", msg.topic, e)
            return

        # Validate minimal fields
        if not isinstance(d, dict):
            return
        if d.get("type") != "break":
            return
        notify_id = str(d.get("notify_id") or "")
        device_id = str(d.get("device_id") or "clupai")
        title = str(d.get("title") or "Mindful Break")
        body = str(d.get("body") or "")
        options = d.get("options") or ["Start", "Postpone (10m)", "Skip"]
        recipe = str(d.get("recipe") or "stretch")
        rule = str(d.get("rule") or "unknown")
        ts = int(d.get("ts") or int(time.time() * 1000))
        dur_s = int(d.get("suggested_duration_s") or 90)

        intent = Intent(
            ts=ts, notify_id=notify_id, device_id=device_id, title=title, body=body,
            options=options, suggested_duration_s=dur_s, recipe=recipe, rule=rule, raw=d
        )
        self.inbox.put(intent)

    def run(self):
        # reconnect loop
        while not self._stop.is_set():
            try:
                self.client.connect(self.host, self.port, keepalive=60)
                self.client.loop_forever(retry_first_connection=True)
            except Exception as e:
                log.error("MQTT loop error: %s", e)
                time.sleep(3)  # backoff

    def stop(self):
        self._stop.set()
        try:
            self.client.disconnect()
        except Exception:
            pass

# ---------------- Decision Publisher ----------------
class DecisionPublisher:
    def __init__(self, client: mqtt.Client, pub_topic: str):
        self.client = client
        self.pub_topic = pub_topic

    def publish(self, notify_id: str, device_id: str, rule: str, action: str, delay_s: int = 0):
        payload = {
            "notify_id": notify_id,
            "device_id": device_id,
            "rule": rule,
            "action": action.lower(),
            "delay_s": int(delay_s)
        }
        self.client.publish(self.pub_topic, json.dumps(
            payload), qos=0, retain=False)
        log.info("Decision -> %s | %s", self.pub_topic, payload)

# ---------------- Toast UI (Tkinter) ----------------
class ToastUI:
    def __init__(self, root: tk.Tk, decision_pub: DecisionPublisher):
        self.root = root
        self.root.withdraw()  # hide root
        self.decision_pub = decision_pub
        self.queue: "queue.Queue[Intent]" = queue.Queue()
        self.seen_ids: Set[str] = set()
        self.active_win: Optional[tk.Toplevel] = None
        self.active_timer: Optional[int] = None

        # Poll queue from MQTT thread
        self.root.after(150, self._poll_queue)

    def enqueue(self, intent: Intent):
        if intent.notify_id and intent.notify_id in self.seen_ids:
            return
        self.queue.put(intent)

    def _poll_queue(self):
        if not self.active_win:
            try:
                intent = self.queue.get_nowait()
                if intent.notify_id:
                    self.seen_ids.add(intent.notify_id)
                self._show_toast(intent)
            except queue.Empty:
                pass
        self.root.after(150, self._poll_queue)

    def _show_toast(self, intent: Intent):
        win = tk.Toplevel(self.root)
        self.active_win = win
        win.title("Mindful Break")
        win.attributes("-topmost", True)
        win.resizable(False, False)

        # Position bottom-right (taskbar aware heuristic)
        screen_w = win.winfo_screenwidth()
        screen_h = win.winfo_screenheight()
        # Estimate height; adjust after pack
        width = WINDOW_WIDTH
        height = 150
        x = screen_w - width - 24
        y = screen_h - height - 72
        win.geometry(f"{width}x{height}+{x}+{y}")

        container = ttk.Frame(win, padding=(12, 10, 12, 10))
        container.pack(fill="both", expand=True)

        title_lbl = ttk.Label(container, text=intent.title, font=(
            "Segoe UI", 11, "bold"), wraplength=width - 24, justify="left")
        title_lbl.pack(anchor="w")

        body_lbl = ttk.Label(container, text=intent.body, font=(
            "Segoe UI", 10), wraplength=width - 24, justify="left")
        body_lbl.pack(anchor="w", pady=(6, 10))

        btns = ttk.Frame(container)
        btns.pack(anchor="e")

        # Button handlers
        def on_start():
            self.decision_pub.publish(
                intent.notify_id, intent.device_id, intent.rule, "start", 0)
            self._open_recipe(intent.recipe, intent.suggested_duration_s)
            self._close_active()

        def on_postpone():
            self.decision_pub.publish(
                intent.notify_id, intent.device_id, intent.rule, "postpone", DEFAULT_POSTPONE_S)
            self._close_active()

        def on_skip():
            self.decision_pub.publish(
                intent.notify_id, intent.device_id, intent.rule, "skip", 0)
            self._close_active()

        # Buttons (order: Start, Postpone, Skip)
        start_btn = ttk.Button(btns, text="Start", command=on_start)
        postpone_btn = ttk.Button(
            btns, text=f"Postpone (10m)", command=on_postpone)
        skip_btn = ttk.Button(btns, text="Skip", command=on_skip)
        start_btn.grid(row=0, column=0, padx=(0, 6))
        postpone_btn.grid(row=0, column=1, padx=(0, 6))
        skip_btn.grid(row=0, column=2)

        # Recompute true height after packing
        win.update_idletasks()
        height = container.winfo_reqheight() + 20
        y = screen_h - height - 72
        win.geometry(f"{width}x{height}+{x}+{y}")

        # Auto-dismiss if no action (silent)
        self.active_timer = win.after(
            WINDOW_TIMEOUT_SILENT_CLOSE * 1000, self._close_active)

        # Close on Escape
        win.bind("<Escape>", lambda e: self._close_active())

    def _close_active(self):
        if self.active_win:
            if self.active_timer:
                try:
                    self.active_win.after_cancel(self.active_timer)
                except Exception:
                    pass
            try:
                self.active_win.destroy()
            except Exception:
                pass
            self.active_win = None
            self.active_timer = None

    def _open_recipe(self, recipe: str, suggested_duration_s: int):
        target = None
        if recipe.lower() == "stretch" and RECIPE_URL_STRETCH:
            target = RECIPE_URL_STRETCH
        elif recipe.lower() == "breathing" and RECIPE_URL_BREATHING:
            target = RECIPE_URL_BREATHING

        if target:
            try:
                # webbrowser handles both local files and URLs
                webbrowser.open(target, new=2, autoraise=True)
            except Exception as e:
                log.warning(
                    "Failed to open recipe resource (%s): %s", recipe, e)

# ---------------- Main App ----------------
class NotifierApp:
    def __init__(self):
        self.intent_queue: "queue.Queue[Intent]" = queue.Queue()

        # One shared MQTT connection for decisions publishing (UI thread)
        try:
            from paho.mqtt.client import CallbackAPIVersion
            self.pub_client = mqtt.Client(
                CallbackAPIVersion.VERSION2, client_id="windows_notifier_pub")
        except Exception:
            self.pub_client = mqtt.Client(client_id="windows_notifier_pub")
        self.pub_client.enable_logger(log)
        # Synchronous connect in a tiny thread so Tk doesn't freeze on startup
        self._connect_pub_thread = threading.Thread(
            target=self._connect_pub, daemon=True)
        self._connect_pub_thread.start()
        self.decision_publisher = DecisionPublisher(self.pub_client, PUB_TOPIC)

        # Subscriber (background)
        self.sub = MqttClient(MQTT_HOST, MQTT_PORT, SUB_TOPIC, self.intent_queue)
        self.sub.start()

        # Tk UI
        self.root = tk.Tk()
        self.ui = ToastUI(self.root, self.decision_publisher)

        # Bridge: move intents from subscriber queue to UI queue
        self.bridge_timer = self.root.after(100, self._bridge_queue)

    def _connect_pub(self):
        while True:
            try:
                self.pub_client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
                self.pub_client.loop_start()
                return
            except Exception as e:
                log.error("Decision publisher connect failed: %s", e)
                time.sleep(3)

    def _bridge_queue(self):
        try:
            while True:
                intent = self.intent_queue.get_nowait()
                self.ui.enqueue(intent)
        except queue.Empty:
            pass
        self.root.after(100, self._bridge_queue)

    def run(self):
        try:
            self.root.mainloop()
        finally:
            try:
                self.sub.stop()
            except Exception:
                pass
            try:
                self.pub_client.loop_stop()
                self.pub_client.disconnect()
            except Exception:
                pass

# ---------------- Entrypoint ----------------

def main():
    log.info("Notifier starting | broker=%s:%d | sub=%s | pub=%s", MQTT_HOST, MQTT_PORT, SUB_TOPIC, PUB_TOPIC)
    # Gentle hint if resources unset
    if not RECIPE_URL_STRETCH:
        log.info("RECIPE_URL_STRETCH not set (set env var to open a stretch resource on Start).")
    if not RECIPE_URL_BREATHING:
        log.info("RECIPE_URL_BREATHING not set (set env var to open a breathing resource on Start).")

    app = NotifierApp()
    app.run()
    log.info("Notifier stopped")


if __name__ == "__main__":
    main()
