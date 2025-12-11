#include <Wire.h>
#include <WiFiNINA.h>
#include <ArduinoMqttClient.h>
#include <ArduinoJson.h>
#include <stdarg.h>  // varargs

// Sensors
#include "MAX30105.h"         // MAX sensor
#include <Adafruit_MPU6050.h>
#include <Adafruit_Sensor.h>
#include <Arduino_LSM6DS3.h>
#include <DHT.h>

// Config
static const char* DEVICE_ID           = "clupai";

// WiFi
static const char* WIFI_SSID           = "clupai";
static const char* WIFI_PASS           = "g68my999";

// MQTT broker
static const char* MQTT_HOST           = "10.250.48.44";
static const uint16_t MQTT_PORT        = 1883;
static const char* MQTT_USERNAME       = "clupa";
static const char* MQTT_PASSWORD       = "zlastroPHy69";

// Topics
static const char* TOPIC_BASE          = "mbreak";
static const char* TOPIC_PPG           = "sensors/ppg";
static const char* TOPIC_IMU           = "sensors/imu";
static const char* TOPIC_ENV           = "sensors/env";
static const char* TOPIC_STATUS        = "status";

// I2C
static const uint32_t I2C_CLOCK_HZ     = 100000UL; // 100 kHz

// Pins
static const uint8_t PIN_DHT           = 2;
static const uint8_t PIN_LDR           = A0;

// DHT type
#define DHTTYPE DHT11  // DHT11

// Cadences
static const uint32_t CADENCE_PPG_MS   = 50;     // 20 Hz
static const uint32_t CADENCE_IMU_MS   = 100;    // 10 Hz
static const uint32_t CADENCE_ENV_MS   = 2000;   // >=2s
static const uint32_t CADENCE_STATUS_MS= 15000;

// JSON sizes
static const size_t JSON_SMALL_CAP     = 256;
static const size_t JSON_MED_CAP       = 384;

// Debug
static const bool DEBUG_LOGS           = true;

// Globals
WiFiClient      net;
MqttClient      mqtt(net);

// Reconnect backoff
uint32_t wifiRetryMs   = 1000;
uint32_t mqttRetryMs   = 1000;
const uint32_t maxBackoffMs = 15000;
uint32_t lastWifiTryMs = 0;
uint32_t lastMqttTryMs = 0;

// Sensors
MAX30105            ppg;
volatile uint32_t   lastIR = 0, lastRED = 0;
bool                hasMAX = false;

Adafruit_MPU6050    mpu;
bool                hasMPU = false;

bool                hasLSM = false;

DHT                 dht(PIN_DHT, DHTTYPE);
bool                hasDHT = false;

// Timers
uint32_t tLastPPG   = 0;
uint32_t tLastIMU   = 0;
uint32_t tLastENV   = 0;
uint32_t tLastBeat  = 0;

// Env cache
float envTempC = NAN, envRH = NAN, envLuxProxy = NAN;

// Utilities
static inline void dbgln(const __FlashStringHelper* s){ if (DEBUG_LOGS) Serial.println(s); }
static inline void dbg(const __FlashStringHelper* s)  { if (DEBUG_LOGS) Serial.print(s); }
static inline void dbg(const char* s)                 { if (DEBUG_LOGS) Serial.print(s); }
static inline void dbgln(const char* s)               { if (DEBUG_LOGS) Serial.println(s); }
static inline void dbgf(const char* fmt, ...) {
  if (!DEBUG_LOGS) return;
  char buf[128];
  va_list ap; va_start(ap, fmt);
  vsnprintf(buf, sizeof(buf), fmt, ap);
  va_end(ap);
  Serial.print(buf);
}

void i2cScan() {
  dbgln(F("\n[I2C] Scanning..."));
  byte found = 0;
  for (uint8_t addr = 1; addr < 127; addr++) {
    Wire.beginTransmission(addr);
    if (Wire.endTransmission() == 0) {
      dbg(F("  - 0x")); if (addr < 16) dbg("0");
      char tmp[4]; sprintf(tmp, "%X", addr); dbg(tmp); dbgln("");
      found++;
    }
  }
  if (!found) dbgln(F("  (no I2C devices found)"));
  dbgln(F(""));
}

bool ensureWiFi() {
  if (WiFi.status() == WL_CONNECTED) return true;
  uint32_t now = millis();
  if (now - lastWifiTryMs < wifiRetryMs) return false;
  lastWifiTryMs = now;

  dbgln(F("[WiFi] Connecting..."));
  WiFi.disconnect();
  int r = WiFi.begin(WIFI_SSID, WIFI_PASS);
  if (r == WL_CONNECTED || WiFi.status() == WL_CONNECTED) {
    dbgln(F("[WiFi] Connected"));
    wifiRetryMs = 1000;
    return true;
  } else {
    wifiRetryMs = min<uint32_t>(wifiRetryMs * 2, maxBackoffMs);
    dbgln(F("[WiFi] Retry later"));
    return false;
  }
}

bool ensureMQTT() {
  if (mqtt.connected()) return true;
  if (!ensureWiFi()) return false;

  uint32_t now = millis();
  if (now - lastMqttTryMs < mqttRetryMs) return false;
  lastMqttTryMs = now;

  dbgln(F("[MQTT] Connecting..."));
  mqtt.setId(DEVICE_ID);
  if (MQTT_USERNAME && MQTT_USERNAME[0] != '\0') {
    mqtt.setUsernamePassword(MQTT_USERNAME, MQTT_PASSWORD);
  }
  if (mqtt.connect(MQTT_HOST, MQTT_PORT)) {
    dbgln(F("[MQTT] Connected"));
    mqttRetryMs = 1000;

    // announce online
    StaticJsonDocument<JSON_SMALL_CAP> doc;
    doc["device_id"] = DEVICE_ID;
    doc["ts_ms"]     = millis();
    doc["online"]    = true;
    char buf[192]; size_t n = serializeJson(doc, buf, sizeof(buf));
    mqtt.beginMessage(String(TOPIC_BASE) + "/" + DEVICE_ID + "/" + TOPIC_STATUS);
    mqtt.write((const uint8_t*)buf, n);
    mqtt.endMessage();
    return true;
  } else {
    mqttRetryMs = min<uint32_t>(mqttRetryMs * 2, maxBackoffMs);
    dbgln(F("[MQTT] Retry later"));
    return false;
  }
}

// publish JSON
bool publishJson(const char* subtopic, JsonDocument& doc) {
  if (!ensureMQTT()) return false;
  char topic[128];
  snprintf(topic, sizeof(topic), "%s/%s/%s", TOPIC_BASE, DEVICE_ID, subtopic);

  char payload[400];
  size_t n = serializeJson(doc, payload, sizeof(payload));
  if (n == 0) return false;

  mqtt.beginMessage(topic);
  mqtt.write((const uint8_t*)payload, n);
  mqtt.endMessage();
  return true;
}

// Sensors
bool initMAX30102() {
  if (!ppg.begin(Wire, I2C_SPEED_STANDARD)) return false; // 100kHz
  ppg.softReset(); delay(100); ppg.clearFIFO();

  ppg.setup();
  ppg.setSampleRate(50);
  ppg.setPulseWidth(411);      // longer pulse
  ppg.setADCRange(4096);
  ppg.setLEDMode(2);           // RED+IR
  ppg.setPulseAmplitudeRed(0x24);
  ppg.setPulseAmplitudeIR(0x24);
  ppg.setFIFOAverage(4);
  ppg.enableFIFORollover();
  ppg.setFIFOAlmostFull(32);
  ppg.clearFIFO();
  return true;
}

void pollMAX() {
  if (!hasMAX) return;
  if (ppg.safeCheck(5)) {
    while (ppg.available()) {
      lastIR  = ppg.getFIFOIR();
      lastRED = ppg.getFIFORed();
      ppg.nextSample();
    }
  }
}

bool initIMU() {
  if (mpu.begin(0x68) || mpu.begin(0x69)) {
    mpu.setAccelerometerRange(MPU6050_RANGE_4_G);
    mpu.setGyroRange(MPU6050_RANGE_500_DEG);
    mpu.setFilterBandwidth(MPU6050_BAND_21_HZ);
    hasMPU = true;
    return true;
  }
  if (IMU.begin()) { hasLSM = true; return true; }
  return false;
}

void readIMU(float& ax, float& ay, float& az, float& gx, float& gy, float& gz) {
  if (hasMPU) {
    sensors_event_t a, g, t;
    mpu.getEvent(&a, &g, &t);
    ax = a.acceleration.x; ay = a.acceleration.y; az = a.acceleration.z;
    gx = g.gyro.x;         gy = g.gyro.y;         gz = g.gyro.z;
  } else if (hasLSM) {
    if (IMU.accelerationAvailable()) IMU.readAcceleration(ax, ay, az);
    if (IMU.gyroscopeAvailable())    IMU.readGyroscope(gx, gy, gz);
  } else ax=ay=az=gx=gy=gz=0;
}

bool initDHT() {
  dht.begin();
  delay(1500);
  float t = dht.readTemperature();
  float h = dht.readHumidity();
  hasDHT = (!isnan(t) && !isnan(h));
  if (hasDHT) { envTempC = t; envRH = h; }
  return hasDHT;
}

void pollDHTandLDR() {
  float t = dht.readTemperature();
  float h = dht.readHumidity();
  if (!isnan(t) && !isnan(h)) { envTempC = t; envRH = h; }
  int raw = analogRead(PIN_LDR);
  envLuxProxy = (raw / 1023.0f) * 1000.0f;
}

// Arduino
void setup() {
  Serial.begin(115200);
  while (!Serial) {}

  dbgln(F("\n=== Mindful Break — MQTT Publisher ==="));
  Wire.begin();
  Wire.setClock(I2C_CLOCK_HZ);

  i2cScan();

  dbg(F("[MAX30102] init... "));
  hasMAX = initMAX30102();
  dbgln(hasMAX ? F("OK") : F("NOT FOUND"));

  dbg(F("[IMU] init... "));
  bool imuOk = initIMU();
  dbgln(imuOk ? F("OK") : F("NOT FOUND"));

  dbg(F("[DHT22] init... "));
  bool dhtOk = initDHT();
  dbgln(dhtOk ? F("OK") : F("n/a (will retry)"));

  pinMode(PIN_LDR, INPUT);

  ensureWiFi();
  ensureMQTT();

  if (mqtt.connected()) {
    StaticJsonDocument<JSON_SMALL_CAP> doc;
    doc["device_id"] = DEVICE_ID;
    doc["ts_ms"]     = millis();
    doc["boot"]      = true;
    publishJson(TOPIC_STATUS, doc);
  }
}

void loop() {
  ensureMQTT();
  mqtt.poll();

  const uint32_t now = millis();

  // drain FIFO
  pollMAX();

  // PPG
  if (hasMAX && (now - tLastPPG >= CADENCE_PPG_MS)) {
    tLastPPG = now;
    StaticJsonDocument<JSON_SMALL_CAP> doc;
    doc["device_id"] = DEVICE_ID;
    doc["ts_ms"]     = now;
    doc["fs_hz"]     = 50;
    doc["ir"]        = lastIR;
    doc["red"]       = lastRED;
    publishJson(TOPIC_PPG, doc);
  }

  // IMU
  if ((hasMPU || hasLSM) && (now - tLastIMU >= CADENCE_IMU_MS)) {
    tLastIMU = now;
    float ax=0, ay=0, az=0, gx=0, gy=0, gz=0;
    readIMU(ax, ay, az, gx, gy, gz);

    StaticJsonDocument<JSON_MED_CAP> doc;
    doc["device_id"] = DEVICE_ID;
    doc["ts_ms"]     = now;
    JsonObject a = doc.createNestedObject("accel_ms2");
    a["x"] = ax; a["y"] = ay; a["z"] = az;
    JsonObject g = doc.createNestedObject("gyro_dps");
    g["x"] = gx; g["y"] = gy; g["z"] = gz;
    publishJson(TOPIC_IMU, doc);
  }

  // ENV (DHT + LDR)
  if (now - tLastENV >= CADENCE_ENV_MS) {
    tLastENV = now;
    pollDHTandLDR();

    StaticJsonDocument<JSON_SMALL_CAP> doc;
    doc["device_id"] = DEVICE_ID;
    doc["ts_ms"]     = now;
    if (!isnan(envTempC))   doc["temp_c"]   = envTempC;
    if (!isnan(envRH))      doc["rh"]       = envRH;
    if (!isnan(envLuxProxy))doc["lux_proxy"]= envLuxProxy;
    publishJson(TOPIC_ENV, doc);
  }

  // Heartbeat
  if (now - tLastBeat >= CADENCE_STATUS_MS) {
    tLastBeat = now;
    StaticJsonDocument<JSON_SMALL_CAP> doc;
    doc["device_id"] = DEVICE_ID;
    doc["ts_ms"]     = now;
    doc["online"]    = mqtt.connected();
    publishJson(TOPIC_STATUS, doc);
  }

  delay(1);
}
