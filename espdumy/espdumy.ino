// =================================================================
//  ESP32 HD430S DUMMY, BANYAK NODE  ->  MQTT TLS
//  Board  : ESP32 DevKit V1
//  Library: PubSubClient (Nick O'Leary), ArduinoJson v7 (Benoit Blanchon)
//           lainnya bawaan core ESP32
//
//  Tugas ESP hanya: kirim data dummy, terima parameter lewat MQTT, simpan.
//  Web pengaturnya ada di laptop (web_laptop.py). Laptop boleh memakai
//  jaringan lain, karena keduanya bertemu di broker.
//
//  Satu ESP bisa meniru sampai MAX_NODE alat HD430S. Tiap node punya
//  topic, nilai, interval, dan relay sendiri. File ini boleh di-upload ke
//  banyak ESP tanpa diubah, ID tiap ESP diambil dari alamat MAC.
//
//  Topic:
//    <topic node>             ESP -> broker   JSON data (format program asli)
//    CTRL_BASE/<id>/cmd       laptop -> ESP   perintah / parameter baru
//    CTRL_BASE/<id>/node/<n>  ESP -> laptop   parameter aktif node n
//    CTRL_BASE/<id>/state     ESP -> laptop   balasan perintah, info ESP
//    CTRL_BASE/all/cmd        laptop -> semua ESP, hanya untuk "siapa saja yang ada"
//
//  Tidak ada pin yang digerakkan. "relay" di JSON hanya simulasi, supaya
//  data palsu tidak bisa menyalakan alat sungguhan.
// =================================================================

#include <Arduino.h>
#include <WiFi.h>
#include <WiFiClientSecure.h>
#include <Preferences.h>
#include <PubSubClient.h>
#include <ArduinoJson.h>
#include <time.h>
#include <math.h>
#include <string.h>

// #################################################################
// 1. YANG PERLU ANDA ISI
// #################################################################

const char* WIFI_SSID = "firosnihbos";
const char* WIFI_PASS = "12345678";

const char*    MQTT_HOST = "mqtt.dpuair.jatimprov.info";
const uint16_t MQTT_PORT = 8883;
const char*    MQTT_USER = "pusda";
const char*    MQTT_PASS = "pusdamqttadmin";

// Harus sama dengan "ctrl_base" di web_laptop.py.
// Sengaja tidak bisa diubah dari web: kalau berubah, laptop kehilangan ESP.
#define CTRL_BASE       "firos/jember/dummy"

// Node pertama, dipakai selama belum pernah diatur dari web
#define DEF_TOPIC       "firos/jember"
#define DEF_INTERVAL_MS 1000

#define MAX_NODE        10

// #################################################################
// 2. KONSTANTA & ROOT CA
// #################################################################

#define TOPIC_ALL         CTRL_BASE "/all/cmd"
#define MQTT_BUF          2048
#define MQTT_RETRY_MS     10000
#define MQTT_HANDSHAKE_S  8
#define WIFI_RETRY_MS     20000
#define STATE_EVERY_MS    15000          // laporan berkala ke laptop
#define TIME_VALID_EPOCH  1700000000UL
#define TZ_OFFSET_S       (7 * 3600)     // WIB, hanya untuk tampilan

const char ROOT_CA[] = R"EOF(
-----BEGIN CERTIFICATE-----
MIIFazCCA1OgAwIBAgIRAIIQz7DSQONZRGPgu2OCiwAwDQYJKoZIhvcNAQELBQAw
TzELMAkGA1UEBhMCVVMxKTAnBgNVBAoTIEludGVybmV0IFNlY3VyaXR5IFJlc2Vh
cmNoIEdyb3VwMRUwEwYDVQQDEwxJU1JHIFJvb3QgWDEwHhcNMTUwNjA0MTEwNDM4
WhcNMzUwNjA0MTEwNDM4WjBPMQswCQYDVQQGEwJVUzEpMCcGA1UEChMgSW50ZXJu
ZXQgU2VjdXJpdHkgUmVzZWFyY2ggR3JvdXAxFTATBgNVBAMTDElTUkcgUm9vdCBY
MTCCAiIwDQYJKoZIhvcNAQEBBQADggIPADCCAgoCggIBAK3oJHP0FDfzm54rVygc
h77ct984kIxuPOZXoHj3dcKi/vVqbvYATyjb3miGbESTtrFj/RQSa78f0uoxmyF+
0TM8ukj13Xnfs7j/EvEhmkvBioZxaUpmZmyPfjxwv60pIgbz5MDmgK7iS4+3mX6U
A5/TR5d8mUgjU+g4rk8Kb4Mu0UlXjIB0ttov0DiNewNwIRt18jA8+o+u3dpjq+sW
T8KOEUt+zwvo/7V3LvSye0rgTBIlDHCNAymg4VMk7BPZ7hm/ELNKjD+Jo2FR3qyH
B5T0Y3HsLuJvW5iB4YlcNHlsdu87kGJ55tukmi8mxdAQ4Q7e2RCOFvu396j3x+UC
B5iPNgiV5+I3lg02dZ77DnKxHZu8A/lJBdiB3QW0KtZB6awBdpUKD9jf1b0SHzUv
KBds0pjBqAlkd25HN7rOrFleaJ1/ctaJxQZBKT5ZPt0m9STJEadao0xAH0ahmbWn
OlFuhjuefXKnEgV4We0+UXgVCwOPjdAvBbI+e0ocS3MFEvzG6uBQE3xDk3SzynTn
jh8BCNAw1FtxNrQHusEwMFxIt4I7mKZ9YIqioymCzLq9gwQbooMDQaHWBfEbwrbw
qHyGO0aoSCqI3Haadr8faqU9GY/rOPNk3sgrDQoo//fb4hVC1CLQJ13hef4Y53CI
rU7m2Ys6xt0nUW7/vGT1M0NPAgMBAAGjQjBAMA4GA1UdDwEB/wQEAwIBBjAPBgNV
HRMBAf8EBTADAQH/MB0GA1UdDgQWBBR5tFnme7bl5AFzgAiIyBpY9umbbjANBgkq
hkiG9w0BAQsFAAOCAgEAVR9YqbyyqFDQDLHYGmkgJykIrGF1XIpu+ILlaS/V9lZL
ubhzEFnTIZd+50xx+7LSYK05qAvqFyFWhfFQDlnrzuBZ6brJFe+GnY+EgPbk6ZGQ
3BebYhtF8GaV0nxvwuo77x/Py9auJ/GpsMiu/X1+mvoiBOv/2X/qkSsisRcOj/KK
NFtY2PwByVS5uCbMiogziUwthDyC3+6WVwW6LLv3xLfHTjuCvjHIInNzktHCgKQ5
ORAzI4JMPJ+GslWYHb4phowim57iaztXOoJwTdwJx4nLCgdNbOhdjsnvzqvHu7Ur
TkXWStAmzOVyyghqpZXjFaH3pO3JLF+l+/+sKAIuvtd7u+Nxe5AW0wdeRlN8NwdC
jNPElpzVmbUq4JUagEiuTDkHzsxHpFKVK7q4+63SM1N95R1NbdWhscdCb+ZAJzVc
oyi3B43njTOQ5yOf+1CceWxG1bQVs5ZufpsMljq4Ui0/1lvh+wjChP4kqKOJ2qxq
4RgqsahDYVvTH9w7jXbyLeiNdd8XM2w9U/t7y0Ff/9yi0GE44Za4rF2LN9d11TPA
mRGunUHBcnWEvgJBQl9nJEiU0Zsnvgc/ubhPgXRR4Xq37Z0j4r7g1SgEEzwxA57d
emyPxgcYxn/eR44/KJ4EBs+lVDR3veyJm+kXQ99b21/+jh5Xos1AnX5iItreGCc=
-----END CERTIFICATE-----
)EOF";

// #################################################################
// 3. PARAMETER TIAP NODE (disimpan di NVS)
// #################################################################

enum WaveMode : uint8_t {
  W_FIX  = 0,   // tetap   : base
  W_RAND = 1,   // acak    : base +/- amp
  W_SINE = 2,   // sinus   : base + amp * sin(), periode = periodS
  W_RAMP = 3    // naik    : base + amp per menit
};

#define ITEM_COUNT 7

struct ItemInfo {
  const char* key;
  const char* label;
};

// Urutan dan nama key sama dengan program HD430S asli
const ItemInfo INFO[ITEM_COUNT] = {
  {"empty_height",    "Empty Height"},
  {"water_level",     "Water Level"},
  {"flow_velocity",   "Flow Velocity"},
  {"instant_flow",    "Instantaneous Flow"},
  {"cumulative_flow", "Cumulative Flow"},
  {"flow_signal",     "Flow Signal"},
  {"level_signal",    "Water Level Signal"},
};

struct ItemCfg {
  bool    on;      // false = tidak ikut di JSON (sama seperti register nonaktif)
  bool    err;     // true  = pura-pura gagal baca -> null
  uint8_t mode;    // WaveMode
  float   base;
  float   amp;     // boleh negatif
};

struct NodeCfg {
  uint32_t magic;          // NODE_MAGIC = slot ini berisi node
  char     name[25];
  char     topic[65];
  bool     send;           // false = node ini berhenti kirim
  bool     retain;
  bool     mbFail;         // true = simulasi Modbus putus, semua data null
  uint32_t intervalMs;
  uint32_t periodS;
  ItemCfg  item[ITEM_COUNT];
  uint8_t  relayMode;      // 0 = manual, 1 = otomatis
  uint8_t  relayItem;
  uint8_t  relayCond;      // 0 = ON jika nilai > threshold, 1 = ON jika nilai < threshold
  uint8_t  relayFail;      // saat data error: 0 = OFF, 1 = ON, 2 = tahan
  float    relayTh;
  float    relayHyst;
};

// Keadaan saat berjalan, tidak disimpan
struct NodeRun {
  float         value[ITEM_COUNT];
  bool          valid[ITEM_COUNT];
  unsigned long rampStart[ITEM_COUNT];
  bool          modbusOk;
  bool          relayOn;
  String        relayReason;
  unsigned long lastSend;
  bool          sendNow;
  bool          report;    // parameter node perlu dilaporkan ke laptop
  uint32_t      sent;
  uint32_t      fail;
};

#define NODE_MAGIC 0x484E4431UL
#define NVS_NS     "hd430snode"          // terpisah dari program asli ("hd430s")

NodeCfg nodes[MAX_NODE];
NodeRun runs[MAX_NODE];

// #################################################################
// 4. STATUS RUNTIME
// #################################################################

Preferences      prefs;
WiFiClientSecure net;
PubSubClient     mqtt(net);

String        devId;                     // 3 byte terakhir MAC
String        topicDev;
String        topicCmd;

bool          wasConnected = false;
unsigned long lastWifiTry  = 0;
unsigned long lastMqttTry  = 0;
unsigned long mqttSince    = 0;
unsigned long lastState    = 0;
unsigned long restartAt    = 0;

// Balasan dikirim dari loop(), bukan dari callback, karena PubSubClient
// memakai buffer yang sama untuk pesan masuk dan keluar.
bool          replyPending = false;
String        replyId      = "";
bool          replyOk      = true;
String        replyMsg     = "";
int           replyNode    = -1;

bool nodeUsed(int n) {
  return n >= 0 && n < MAX_NODE && nodes[n].magic == NODE_MAGIC;
}

uint8_t nodeCount() {
  uint8_t c = 0;
  for (int n = 0; n < MAX_NODE; n++) {
    c += nodeUsed(n) ? 1 : 0;
  }
  return c;
}

// Laporkan semua node dan info ESP pada putaran loop berikutnya
void markAll() {
  for (int n = 0; n < MAX_NODE; n++) {
    runs[n].report = nodeUsed(n);
  }
  replyPending = true;
}

// #################################################################
// 5. FUNGSI JSON (sama dengan program asli, supaya format identik)
// #################################################################

String jsonEsc(const String& s) {
  String o;
  o.reserve(s.length() + 4);
  for (size_t i = 0; i < s.length(); i++) {
    char c = s[i];
    if (c == '"' || c == '\\') {
      o += '\\';
      o += c;
    } else if ((uint8_t)c < 0x20) {
      char b[8];
      snprintf(b, sizeof(b), "\\u%04x", c);
      o += b;
    } else {
      o += c;
    }
  }
  return o;
}

String jNum(float v, bool ok) {
  if (!ok || !isfinite(v)) {
    return "null";
  }
  return String(v, 4);
}

void jsonKey(String& j, const char* key) {
  if (j.length() > 0) {
    char last = j[j.length() - 1];
    if (last != '{' && last != '[') {
      j += ',';
    }
  }
  j += '"';
  j += key;
  j += "\":";
}

void jsonStr(String& j, const char* key, const String& v) {
  jsonKey(j, key);
  j += '"';
  j += jsonEsc(v);
  j += '"';
}

void jsonNum(String& j, const char* key, long v) {
  jsonKey(j, key);
  j += String(v);
}

void jsonBool(String& j, const char* key, bool v) {
  jsonKey(j, key);
  j += v ? "true" : "false";
}

void jsonRaw(String& j, const char* key, const String& raw) {
  jsonKey(j, key);
  j += raw;
}

// #################################################################
// 6. SIMPAN / MUAT NODE
// #################################################################

void setItem(ItemCfg& c, bool on, uint8_t mode, float base, float amp) {
  c.on = on;
  c.err = false;
  c.mode = mode;
  c.base = base;
  c.amp = amp;
}

void defaultNode(NodeCfg& c, const char* name, const char* topic) {
  memset(&c, 0, sizeof(c));
  c.magic = NODE_MAGIC;
  strncpy(c.name, name, sizeof(c.name) - 1);
  strncpy(c.topic, topic, sizeof(c.topic) - 1);
  c.send = true;
  c.intervalMs = DEF_INTERVAL_MS;
  c.periodS = 120;

  // Yang aktif sama dengan program asli: 3 data flow nonaktif.
  // Empty height turun saat water level naik (jumlahnya tetap 5 m).
  setItem(c.item[0], true,  W_SINE, 3.0f,    -0.3f);
  setItem(c.item[1], true,  W_SINE, 2.0f,     0.3f);
  setItem(c.item[2], false, W_RAND, 1.2f,     0.1f);
  setItem(c.item[3], false, W_RAND, 4.5f,     0.3f);
  setItem(c.item[4], false, W_RAMP, 1000.0f,  270.0f);   // 4.5 m3/s = 270 m3/menit
  setItem(c.item[5], true,  W_RAND, 80.0f,    3.0f);
  setItem(c.item[6], true,  W_RAND, 85.0f,    2.0f);

  c.relayItem = 1;
  c.relayTh = 2.1f;
  c.relayHyst = 0.05f;
}

void resetRun(int n) {
  NodeRun& r = runs[n];
  for (uint8_t i = 0; i < ITEM_COUNT; i++) {
    r.value[i] = NAN;
    r.valid[i] = false;
    r.rampStart[i] = millis();
  }
  r.modbusOk = false;
  r.relayOn = false;
  r.relayReason = "mode manual";
  r.lastSend = 0;
  r.sendNow = true;
  r.report = true;
  r.sent = 0;
  r.fail = 0;
}

String nvsKey(int n) {
  return "n" + String(n);
}

bool saveNode(int n) {
  prefs.begin(NVS_NS, false);
  size_t w = prefs.putBytes(nvsKey(n).c_str(), &nodes[n], sizeof(NodeCfg));
  prefs.end();
  return w == sizeof(NodeCfg);
}

void deleteNode(int n) {
  memset(&nodes[n], 0, sizeof(NodeCfg));
  prefs.begin(NVS_NS, false);
  prefs.remove(nvsKey(n).c_str());
  prefs.end();
}

void clearAll() {
  prefs.begin(NVS_NS, false);
  prefs.clear();
  prefs.end();
}

void loadNodes() {
  prefs.begin(NVS_NS, false);
  for (int n = 0; n < MAX_NODE; n++) {
    memset(&nodes[n], 0, sizeof(NodeCfg));
    String k = nvsKey(n);
    if (prefs.isKey(k.c_str()) &&
        prefs.getBytesLength(k.c_str()) == sizeof(NodeCfg)) {
      prefs.getBytes(k.c_str(), &nodes[n], sizeof(NodeCfg));
    }
  }
  prefs.end();

  if (nodeCount() == 0) {
    defaultNode(nodes[0], "Node 1", DEF_TOPIC);
  }
  for (int n = 0; n < MAX_NODE; n++) {
    resetRun(n);
  }
}

// #################################################################
// 7. DATA DUMMY & RELAY SIMULASI
// #################################################################

float dummyValue(int n, uint8_t i) {
  const NodeCfg& c = nodes[n];
  const ItemCfg& it = c.item[i];

  switch (it.mode) {
    case W_RAND:
      return it.base + it.amp * ((float)random(-1000, 1001) / 1000.0f);

    case W_SINE: {
      unsigned long period = c.periodS * 1000UL;
      // tiap node digeser sedikit supaya grafiknya tidak persis sama
      float phase = (float)(millis() % period) / (float)period + (float)n / MAX_NODE;
      return it.base + it.amp * sinf(2.0f * (float)PI * phase);
    }

    case W_RAMP: {
      double menit = (millis() - runs[n].rampStart[i]) / 60000.0;
      return (float)(it.base + it.amp * menit);
    }

    default:
      return it.base;
  }
}

void sampleDummy(int n) {
  const NodeCfg& c = nodes[n];
  NodeRun& r = runs[n];
  uint8_t okCount = 0;
  uint8_t errCount = 0;

  for (uint8_t i = 0; i < ITEM_COUNT; i++) {
    if (!c.item[i].on) {
      r.valid[i] = false;
      continue;
    }
    r.value[i] = dummyValue(n, i);
    r.valid[i] = !c.mbFail && !c.item[i].err && isfinite(r.value[i]);
    if (r.valid[i]) {
      okCount++;
    } else {
      errCount++;
    }
  }
  r.modbusOk = (okCount > 0 && errCount == 0);
}

// Logika sama dengan program asli, tetapi tidak menggerakkan pin
void relayAuto(int n) {
  const NodeCfg& c = nodes[n];
  NodeRun& r = runs[n];
  if (c.relayMode != 1) {
    return;
  }

  uint8_t i = c.relayItem;
  if (!r.valid[i]) {
    if (c.relayFail == 0) {
      r.relayOn = false;
      r.relayReason = "data error -> OFF";
    } else if (c.relayFail == 1) {
      r.relayOn = true;
      r.relayReason = "data error -> ON";
    } else {
      r.relayReason = "data error -> tahan";
    }
    return;
  }

  float v = r.value[i];
  bool nyala = (c.relayCond == 0) ? (v > c.relayTh) : (v < c.relayTh);
  bool padam = (c.relayCond == 0) ? (v < c.relayTh - c.relayHyst)
                                  : (v > c.relayTh + c.relayHyst);
  String vs = String(INFO[i].label) + " = " + String(v, 3);

  if (nyala) {
    r.relayOn = true;
    r.relayReason = vs + ", lewat threshold " + String(c.relayTh, 3);
  } else if (padam) {
    r.relayOn = false;
    r.relayReason = vs + ", belum lewat threshold " + String(c.relayTh, 3);
  } else {
    r.relayReason = vs + " (zona hysteresis)";
  }
}

// Isi dan urutan sama dengan buildPayload() mode JSON di program asli
String buildPayload(int n) {
  const NodeCfg& c = nodes[n];
  const NodeRun& r = runs[n];
  String out;
  out.reserve(400);
  out += '{';

  for (uint8_t i = 0; i < ITEM_COUNT; i++) {
    if (!c.item[i].on) {
      continue;
    }
    jsonRaw(out, INFO[i].key, jNum(r.value[i], r.valid[i]));
  }

  jsonBool(out, "relay", r.relayOn);
  jsonStr(out, "relay_mode", c.relayMode ? "auto" : "manual");
  jsonBool(out, "modbus_ok", r.modbusOk);
  jsonNum(out, "rssi", WiFi.RSSI());
  jsonNum(out, "uptime", (long)(millis() / 1000));

  out += '}';
  return out;
}

void sendTick(int n) {
  const NodeCfg& c = nodes[n];
  NodeRun& r = runs[n];
  unsigned long now = millis();
  if (!r.sendNow && now - r.lastSend < c.intervalMs) {
    return;
  }
  r.sendNow = false;
  r.lastSend = now;

  sampleDummy(n);
  relayAuto(n);

  if (!c.send) {
    return;
  }

  String p = buildPayload(n);
  if (mqtt.publish(c.topic, p.c_str(), c.retain)) {
    r.sent++;
    Serial.printf("Kirim [%s]: %s\n", c.topic, p.c_str());
  } else {
    r.fail++;
    Serial.printf("Gagal kirim [%s]\n", c.topic);
  }
}

// #################################################################
// 8. TERIMA PERINTAH DARI LAPTOP
// #################################################################

// Pembaca nilai: key tidak ada = tidak diubah (true), tipe/isi salah = false

bool readBool(JsonVariantConst v, bool& out) {
  if (v.isNull()) return true;
  if (!v.is<bool>()) return false;
  out = v.as<bool>();
  return true;
}

bool readFloat(JsonVariantConst v, float& out) {
  if (v.isNull()) return true;
  if (!v.is<float>()) return false;
  float f = v.as<float>();
  if (!isfinite(f) || fabsf(f) > 1e9f) return false;
  out = f;
  return true;
}

bool readU32(JsonVariantConst v, uint32_t& out, uint32_t lo, uint32_t hi) {
  if (v.isNull()) return true;
  if (!v.is<uint32_t>()) return false;
  uint32_t n = v.as<uint32_t>();
  if (n < lo || n > hi) return false;
  out = n;
  return true;
}

bool readU8(JsonVariantConst v, uint8_t& out, uint8_t hi) {
  uint32_t n = out;
  if (!readU32(v, n, 0, hi)) return false;
  out = (uint8_t)n;
  return true;
}

// Ubah salinan config. Mengembalikan "" jika semua valid, selain itu pesan error.
// self = slot node ini, untuk memeriksa topic yang bentrok dengan node lain.
String applyParams(JsonObjectConst p, NodeCfg& c, int self) {
  if (!readBool(p["send"], c.send))         return "send harus true/false";
  if (!readBool(p["retain"], c.retain))     return "retain harus true/false";
  if (!readBool(p["mb_fail"], c.mbFail))    return "mb_fail harus true/false";
  if (!readU32(p["interval"], c.intervalMs, 500, 3600000)) {
    return "Interval harus 500 - 3600000 ms";
  }
  if (!readU32(p["period"], c.periodS, 2, 86400)) {
    return "Periode sinus harus 2 - 86400 detik";
  }

  if (!p["name"].isNull()) {
    String s = String(p["name"] | "");
    s.trim();
    if (s.length() == 0 || s.length() >= sizeof(c.name)) {
      return "Nama node harus 1 - 24 karakter";
    }
    memset(c.name, 0, sizeof(c.name));
    strncpy(c.name, s.c_str(), sizeof(c.name) - 1);
  }

  if (!p["topic"].isNull()) {
    String t = String(p["topic"] | "");
    t.trim();
    if (t.length() == 0 || t.length() >= sizeof(c.topic)) {
      return "Topic harus 1 - 64 karakter";
    }
    if (t.indexOf('#') >= 0 || t.indexOf('+') >= 0) {
      return "Topic tidak boleh berisi # atau +";
    }
    // cegah data dummy masuk ke jalur perintah
    if (t == CTRL_BASE || t.startsWith(CTRL_BASE "/")) {
      return "Topic data tidak boleh di bawah topic kontrol " CTRL_BASE;
    }
    memset(c.topic, 0, sizeof(c.topic));
    strncpy(c.topic, t.c_str(), sizeof(c.topic) - 1);
  }
  for (int n = 0; n < MAX_NODE; n++) {
    if (n != self && nodeUsed(n) && strcmp(nodes[n].topic, c.topic) == 0) {
      return String("Topic sudah dipakai ") + nodes[n].name;
    }
  }

  for (uint8_t i = 0; i < ITEM_COUNT; i++) {
    JsonObjectConst o = p["items"][INFO[i].key];
    if (o.isNull()) {
      continue;
    }
    ItemCfg& it = c.item[i];
    bool ok = readBool(o["on"], it.on) && readBool(o["err"], it.err) &&
              readU8(o["mode"], it.mode, W_RAMP) &&
              readFloat(o["base"], it.base) && readFloat(o["amp"], it.amp);
    if (!ok) {
      return String("Nilai tidak valid pada ") + INFO[i].label;
    }
  }

  JsonObjectConst r = p["relay"];
  if (!r.isNull()) {
    bool ok = readU8(r["mode"], c.relayMode, 1) &&
              readU8(r["item"], c.relayItem, ITEM_COUNT - 1) &&
              readU8(r["cond"], c.relayCond, 1) &&
              readU8(r["fail"], c.relayFail, 2) &&
              readFloat(r["th"], c.relayTh) && readFloat(r["hyst"], c.relayHyst);
    if (!ok) {
      return "Nilai relay tidak valid";
    }
    c.relayHyst = fabsf(c.relayHyst);
    if (c.relayMode == 1 && !c.item[c.relayItem].on) {
      return String("Relay otomatis memakai ") + INFO[c.relayItem].label +
             ", aktifkan dulu datanya";
    }
  }
  return "";
}

// Pakai config baru lalu simpan. Tulis flash hanya jika memang berubah.
String commitNode(int n, const NodeCfg& next) {
  NodeCfg& c = nodes[n];
  if (memcmp(&next, &c, sizeof(c)) == 0) {
    return "Tidak ada yang berubah";
  }

  for (uint8_t i = 0; i < ITEM_COUNT; i++) {
    if (memcmp(&next.item[i], &c.item[i], sizeof(ItemCfg)) != 0) {
      runs[n].rampStart[i] = millis();
    }
  }

  memcpy(&c, &next, sizeof(c));
  if (c.relayMode == 0) {
    runs[n].relayReason = "mode manual";
  }
  runs[n].sendNow = true;
  return saveNode(n) ? "Parameter diterapkan dan disimpan di ESP"
                     : "Diterapkan, tetapi GAGAL disimpan ke flash";
}

void reply(bool ok, const String& msg) {
  replyOk = ok;
  replyMsg = msg;
  replyPending = true;
}

void cmdAdd(JsonObjectConst doc) {
  int slot = -1;
  for (int n = MAX_NODE - 1; n >= 0; n--) {
    if (!nodeUsed(n)) {
      slot = n;
    }
  }
  if (slot < 0) {
    return reply(false, String("ESP ini sudah penuh, maksimal ") + MAX_NODE + " node");
  }

  JsonObjectConst p = doc["p"];
  if (p["name"].isNull() || p["topic"].isNull()) {
    return reply(false, "Nama dan topic node wajib diisi");
  }

  NodeCfg next;
  defaultNode(next, "", "");         // yang tidak disebut di p memakai nilai awal
  String err = applyParams(p, next, slot);
  if (err.length() > 0) {
    return reply(false, err);
  }

  memcpy(&nodes[slot], &next, sizeof(next));
  resetRun(slot);
  replyNode = slot;
  bool saved = saveNode(slot);
  // Node bawaan belum tentu pernah disimpan. Simpan juga, kalau tidak
  // node itu hilang setelah restart karena slot lain sudah terisi.
  for (int n = 0; n < MAX_NODE; n++) {
    if (n != slot && nodeUsed(n)) {
      saved = saveNode(n) && saved;
    }
  }
  reply(true, saved ? String(next.name) + " ditambahkan dan disimpan di ESP"
                    : String(next.name) + " ditambahkan, tetapi GAGAL disimpan ke flash");
}

void onMessage(char* topic, uint8_t* payload, unsigned int len) {
  bool toAll = strcmp(topic, TOPIC_ALL) == 0;

  JsonDocument doc;
  DeserializationError e = deserializeJson(doc, (const char*)payload, len);
  String op = e ? String("") : String(doc["op"] | "");

  if (toAll) {
    // jalur bersama hanya boleh bertanya, tidak boleh mengubah apa pun
    if (op == "get") {
      markAll();
    }
    return;
  }

  replyId = e ? String("") : String(doc["id"] | "");
  replyNode = -1;
  if (e) {
    return reply(false, String("JSON perintah rusak: ") + e.c_str());
  }
  Serial.printf("Perintah: %s\n", op.c_str());

  if (op == "get") {
    markAll();
    return reply(true, "Data terbaru sudah dibaca");
  }
  if (op == "add") {
    return cmdAdd(doc.as<JsonObjectConst>());
  }

  if (op == "restart" || op == "reset") {
    // Pesan yang datang tepat setelah subscribe bisa jadi pesan retained.
    // Tanpa jeda ini ESP bisa restart terus-menerus.
    if (millis() - mqttSince < 5000) {
      return reply(false, "ESP baru tersambung, coba lagi 5 detik");
    }
    if (op == "reset") {
      clearAll();
    }
    restartAt = millis() + 1500;
    return reply(true, op == "reset" ? "Semua node dihapus, ESP kembali ke awal dan restart"
                                     : "ESP restart");
  }

  // ----- perintah untuk satu node -----
  int n = doc["node"] | -1;
  if (!nodeUsed(n)) {
    return reply(false, "Node tidak ada di ESP ini");
  }

  if (op == "del") {
    if (nodeCount() <= 1) {
      return reply(false, "Node terakhir tidak bisa dihapus. Matikan \"Kirim data\" saja");
    }
    String name = nodes[n].name;
    deleteNode(n);
    // node bawaan yang tersisa mungkin belum pernah disimpan
    for (int i = 0; i < MAX_NODE; i++) {
      if (nodeUsed(i)) {
        saveNode(i);
      }
    }
    return reply(true, name + " dihapus");
  }

  runs[n].report = true;
  replyNode = n;
  NodeCfg next;
  memcpy(&next, &nodes[n], sizeof(next));

  if (op == "set") {
    String err = applyParams(doc["p"], next, n);
    if (err.length() > 0) {
      return reply(false, err);      // ditolak utuh, tidak ada yang berubah
    }
    return reply(true, commitNode(n, next));
  }

  if (op == "relay") {
    if (!doc["on"].is<bool>()) {
      return reply(false, "Perintah relay butuh on = true/false");
    }
    next.relayMode = 0;              // sama dengan program asli: pindah ke manual
    commitNode(n, next);
    runs[n].relayOn = doc["on"].as<bool>();
    runs[n].relayReason = "manual dari laptop";
    runs[n].sendNow = true;
    return reply(true, runs[n].relayOn ? "Relay simulasi ON" : "Relay simulasi OFF");
  }

  reply(false, "Perintah tidak dikenal");
}

// #################################################################
// 9. LAPORAN KE LAPTOP
// #################################################################

String timeString() {
  time_t now = time(nullptr);
  if (now < (time_t)TIME_VALID_EPOCH) {
    return "-";
  }
  struct tm t;
  localtime_r(&now, &t);
  char b[24];
  strftime(b, sizeof(b), "%Y-%m-%d %H:%M:%S", &t);
  return String(b);
}

String buildNode(int n) {
  const NodeCfg& c = nodes[n];
  const NodeRun& r = runs[n];
  String j;
  j.reserve(1300);
  j += '{';

  jsonKey(j, "run");
  j += '{';
  jsonBool(j, "relay", r.relayOn);
  jsonStr(j, "why", r.relayReason);
  jsonNum(j, "sent", (long)r.sent);
  jsonNum(j, "fail", (long)r.fail);
  j += '}';

  jsonKey(j, "cfg");
  j += '{';
  jsonStr(j, "name", c.name);
  jsonStr(j, "topic", c.topic);
  jsonBool(j, "send", c.send);
  jsonBool(j, "retain", c.retain);
  jsonBool(j, "mb_fail", c.mbFail);
  jsonNum(j, "interval", (long)c.intervalMs);
  jsonNum(j, "period", (long)c.periodS);

  jsonKey(j, "items");
  j += '{';
  for (uint8_t i = 0; i < ITEM_COUNT; i++) {
    const ItemCfg& it = c.item[i];
    jsonKey(j, INFO[i].key);
    j += '{';
    jsonBool(j, "on", it.on);
    jsonBool(j, "err", it.err);
    jsonNum(j, "mode", it.mode);
    jsonRaw(j, "base", jNum(it.base, true));
    jsonRaw(j, "amp", jNum(it.amp, true));
    j += '}';
  }
  j += '}';

  jsonKey(j, "relay");
  j += '{';
  jsonNum(j, "mode", c.relayMode);
  jsonNum(j, "item", c.relayItem);
  jsonNum(j, "cond", c.relayCond);
  jsonRaw(j, "th", jNum(c.relayTh, true));
  jsonRaw(j, "hyst", jNum(c.relayHyst, true));
  jsonNum(j, "fail", c.relayFail);
  j += '}';

  j += '}';
  j += '}';
  return j;
}

String buildState() {
  String j;
  j.reserve(500);
  j += '{';
  jsonStr(j, "id", replyId);
  jsonBool(j, "ok", replyOk);
  jsonStr(j, "msg", replyMsg);
  jsonNum(j, "node", replyNode);

  jsonKey(j, "dev");
  j += '{';
  jsonStr(j, "ip", WiFi.localIP().toString());
  jsonStr(j, "ssid", WIFI_SSID);
  jsonNum(j, "rssi", WiFi.RSSI());
  jsonNum(j, "up", (long)(millis() / 1000));
  jsonNum(j, "heap", (long)ESP.getFreeHeap());
  jsonStr(j, "time", timeString());
  jsonNum(j, "max", MAX_NODE);
  j += '}';

  // daftar slot terisi, supaya laptop tahu node mana yang sudah dihapus
  jsonKey(j, "nodes");
  j += '[';
  for (int n = 0; n < MAX_NODE; n++) {
    if (!nodeUsed(n)) {
      continue;
    }
    if (j[j.length() - 1] != '[') {
      j += ',';
    }
    j += String(n);
  }
  j += ']';

  j += '}';
  return j;
}

void stateTick() {
  if (millis() - lastState >= STATE_EVERY_MS) {
    markAll();
  }
  if (!replyPending) {
    return;
  }
  lastState = millis();

  // Node dulu, balasan terakhir: saat laptop menerima balasan,
  // parameter terbaru sudah pasti sampai.
  for (int n = 0; n < MAX_NODE; n++) {
    if (nodeUsed(n) && runs[n].report) {
      String t = topicDev + "/node/" + String(n);
      if (!mqtt.publish(t.c_str(), buildNode(n).c_str(), false)) {
        Serial.printf("Gagal lapor node %d\n", n);
      }
    }
    runs[n].report = false;
  }
  if (!mqtt.publish((topicDev + "/state").c_str(), buildState().c_str(), false)) {
    Serial.println("Gagal kirim state");
  }

  replyPending = false;
  replyId = "";
  replyOk = true;
  replyMsg = "";
  replyNode = -1;
}

// #################################################################
// 10. WIFI & MQTT
// #################################################################

void wifiLoop() {
  if (WiFi.status() == WL_CONNECTED) {
    if (!wasConnected) {
      wasConnected = true;
      Serial.printf("WiFi tersambung, IP: %s\n", WiFi.localIP().toString().c_str());
      configTime(TZ_OFFSET_S, 0, "pool.ntp.org", "time.google.com");
    }
    return;
  }

  if (wasConnected) {
    wasConnected = false;
    lastWifiTry = millis();
    Serial.println("WiFi terputus, mencoba ulang...");
  }
  if (millis() - lastWifiTry > WIFI_RETRY_MS) {
    lastWifiTry = millis();
    Serial.printf("Belum tersambung ke WiFi \"%s\", mencoba lagi...\n", WIFI_SSID);
    WiFi.disconnect();
    WiFi.begin(WIFI_SSID, WIFI_PASS);
  }
}

const char* mqttStateText(int st) {
  switch (st) {
    case -4: return "TIMEOUT";
    case -3: return "CONNECTION LOST";
    case -2: return "GAGAL KONEK (TLS/DNS/jaringan)";
    case  2: return "BAD CLIENT ID";
    case  3: return "BROKER UNAVAILABLE";
    case  4: return "USERNAME/PASSWORD SALAH";
    case  5: return "DITOLAK BROKER";
    default: return "?";
  }
}

void mqttConnect() {
  if (lastMqttTry != 0 && millis() - lastMqttTry < MQTT_RETRY_MS) {
    return;
  }

  // Verifikasi sertifikat butuh jam yang benar
  if (time(nullptr) < (time_t)TIME_VALID_EPOCH) {
    static unsigned long lastMsg = 0;
    if (millis() - lastMsg > 10000) {
      lastMsg = millis();
      Serial.println("Menunggu waktu NTP (UDP port 123)...");
    }
    return;
  }
  lastMqttTry = millis();

  Serial.printf("Menghubungkan MQTT %s:%u ... ", MQTT_HOST, MQTT_PORT);
  if (!mqtt.connect(("hd430s-dummy-" + devId).c_str(), MQTT_USER, MQTT_PASS)) {
    Serial.printf("gagal, state=%d (%s)\n", mqtt.state(), mqttStateText(mqtt.state()));
    char eb[100];
    if (net.lastError(eb, sizeof(eb)) != 0) {
      Serial.printf("  TLS: %s\n", eb);
    }
    return;
  }

  Serial.println("BERHASIL");
  mqttSince = millis();
  mqtt.subscribe(topicCmd.c_str(), 1);
  mqtt.subscribe(TOPIC_ALL, 1);
  Serial.printf("Menunggu perintah di %s\n", topicCmd.c_str());
  markAll();                // langsung laporkan semua node ke laptop
}

// #################################################################
// 11. SETUP & LOOP
// #################################################################

void setup() {
  Serial.begin(115200);
  delay(300);
  Serial.println("\n===== HD430S DUMMY -> MQTT TLS =====");

  uint64_t mac = ESP.getEfuseMac();
  char b[8];
  snprintf(b, sizeof(b), "%02x%02x%02x", (unsigned)((mac >> 24) & 0xFF),
           (unsigned)((mac >> 32) & 0xFF), (unsigned)((mac >> 40) & 0xFF));
  devId = b;
  topicDev = String(CTRL_BASE "/") + devId;
  topicCmd = topicDev + "/cmd";

  loadNodes();
  randomSeed(esp_random());
  Serial.printf("ID ESP: %s, jumlah node: %u\n", devId.c_str(), (unsigned)nodeCount());

  WiFi.persistent(false);
  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(true);
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  lastWifiTry = millis();
  Serial.printf("Konek ke WiFi: %s\n", WIFI_SSID);

  net.setCACert(ROOT_CA);
  net.setHandshakeTimeout(MQTT_HANDSHAKE_S);
  mqtt.setServer(MQTT_HOST, MQTT_PORT);
  mqtt.setCallback(onMessage);
  mqtt.setBufferSize(MQTT_BUF);
  mqtt.setKeepAlive(30);
  mqtt.setSocketTimeout(5);
}

void loop() {
  wifiLoop();

  if (WiFi.status() == WL_CONNECTED) {
    if (mqtt.connected()) {
      mqtt.loop();
      stateTick();
      for (int n = 0; n < MAX_NODE; n++) {
        if (nodeUsed(n)) {
          sendTick(n);
        }
      }
    } else {
      mqttConnect();
    }
  }

  if (restartAt != 0 && millis() > restartAt) {
    ESP.restart();
  }
  delay(2);
}