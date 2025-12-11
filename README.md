# Mindful Break Recommender System
Multi-sensor IoT prototype that monitors physiology, posture, and environment to trigger state-tailored micro-break prompts.

## Overview
Desk work drives prolonged sitting and stress; this prototype closes the loop by sensing HR/HRV, posture, and ambient conditions, analysing them on-device and on a Raspberry Pi, and nudging the user with actionable micro-breaks. It demonstrates an end-to-end edge-to-cloudish pipeline suitable for digital well-being research and rapid prototyping. If you want to learn more about related work and design choices, see the literature review: https://drive.google.com/file/d/1sAZS9LCvvzMc9qCU-OO66FwzYaWIBZ-f/view?usp=sharing

## Key Features
- Multi-sensor capture: MAX30102 PPG, IMU (LSM6DS3/MPU6050), DHT22, and LDR.
- MQTT-based edge streaming from Arduino Nano 33 IoT with topic schema `mbreak/<device_id>/sensors/{ppg, imu, env}`.
- Python microservices for ingest, HRV analytics (AVNN, SDNN, RMSSD), posture estimation, and comfort smoothing.
- Rule-based recommender issues stretch vs breathing prompts with cooldowns and deduplication.
- Streamlit dashboard for live signals and states.
- Windows notifier client for actionable prompts (Start / Postpone / Skip).

## System Architecture
Sensing (PPG, IMU, DHT22, LDR) -> Edge (Arduino Nano 33 IoT packages and publishes via MQTT) -> Processing (Raspberry Pi microservices: ingest, HRV/posture/env workers, recommender) -> Feedback (Streamlit dashboard + Windows notification client). Built with Arduino C++, MQTT, Python 3, Streamlit, and Win10 toast notifications.

## Repository Layout
```
arduino-sketch/     Arduino Nano 33 IoT sketch for multi-sensor sampling and MQTT publish.
pi/                 Python microservices (ingest, HRV, posture, environment, recommender, dashboard).
windows/            Windows notification client for user-facing break prompts.
```

## Getting Started
**Prerequisites:** Arduino IDE/CLI for Nano 33 IoT, Python 3.10+, Raspberry Pi OS or Linux, MQTT broker (e.g., Mosquitto), Streamlit, and a Windows machine for notifications.

**Setup:**
- Clone the repo: `git clone https://github.com/.../mindful-break-recommender-system && cd mindful-break-recommender-system`.
- Arduino: open `arduino-sketch/arduino-sketch.cpp`, set Wi-Fi + MQTT broker credentials, install board/sensor libraries, and flash to the Nano 33 IoT.
- Broker: run Mosquitto (or another broker) and ensure topics like `mbreak/<device_id>/sensors/*` are allowed.
- Python deps: `cd pi && python -m venv .venv && .\.venv\Scripts\activate && pip install -r requirements.txt` (adjust path for Unix).
- Config: set environment variables or a `.env` with broker host, port, and device/topic IDs shared by all services.
- Run services (in separate shells/tmux):
  - `python ingest.py`
  - `python hrv_worker.py`, `python posture_worker.py`, `python env_worker.py`
  - `python recommender.py`
- Dashboard: `streamlit run dashboard.py` to visualise signals and states.
- Windows notifier: install requirements in `windows/` and run `python notifier.py` (or package to .exe) on the user’s PC that should receive prompts.

## How It Works
**Signal acquisition:** PPG sampled ~50 Hz (published ~20 Hz); IMU at 10 Hz for orientation/micro-motions; environment (temperature/humidity/light) at 0.5 Hz. All streams are MQTT-published under device-scoped topics.

**Processing & analytics:** `ingest` subscribes and stores NDJSON. `hrv_worker` applies peak detection on PPG, deriving HR and rolling HRV metrics (AVNN, SDNN, RMSSD). `posture_worker` fuses accelerometer + gyro (complementary filter + EMA) to estimate trunk pitch and flags sustained slouch beyond a calibrated angle. `env_worker` smooths ambient readings and derives comfort signals.

**Break recommendation logic:** `recommender` fuses HRV, posture, and environment states with rule-based logic. Low HRV or sustained slouch triggers a stretch or breathing prompt; neutral/combined states are ignored or damped. Cooldowns and deduplication prevent back-to-back prompts; feedback is sent to the dashboard and notifier.

## Evaluation & Limitations
- Pilot with one participant across four structured sessions (baseline sitting, typing with micro-motions, deliberate slouching, environment shifts); realistic noise and occasional data gaps were observed.
- End-to-end latency measured in tens to low hundreds of milliseconds on Raspberry Pi; MQTT reliability acceptable with minor packet loss tolerance.
- Limitations: low-cost PPG susceptible to motion artefacts; single-participant pilot with simulated low-HRV episodes; calibration-dependent posture thresholds; not yet validated across diverse users or hardware variants.

## Future Work
- ML-based denoising and motion artefact rejection for PPG and IMU.
- Adaptive, personalised thresholds for HRV and posture states.
- Multi-user support with device registry and per-user preferences.
- Cloud or containerised deployment with centralized logging and metrics.
- Additional break types and behavioural adherence tracking.

## Acknowledgements
Developed as part of Deakin University’s SIT225: Data Capture Technologies (2025). Builds on prior work in PPG-based HR/HRV estimation, posture detection, and micro-break interventions for digital well-being.
