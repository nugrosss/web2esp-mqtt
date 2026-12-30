// =================================================================
//  ESP32 HD430S MODBUS  ->  WEB LOKAL + MQTT
//  Board  : ESP32 DevKit V1
//  Library: ModbusMaster (Doc Walker), PubSubClient (Nick O'Leary)
//           WiFi, WebServer, Preferences, ESPmDNS (bawaan ESP32)
//
//  - Data sensor hanya disimpan di RAM (nilai terakhir), TIDAK ada data logger
//  - Web disimpan di flash ESP32 (tidak perlu internet)
//  - Belum ada WiFi tersimpan  -> mode AP "HD430S-Setup" (http://192.168.4.1)
//  - WiFi tersimpan            -> langsung konek ke WiFi saat menyala
//  - Gagal konek 2 menit       -> AP setup ikut menyala (WiFi tetap dicoba ulang)
//  - Tahan tombol BOOT 5 detik -> hapus WiFi & IP, kembali ke mode setup
// =================================================================

#include <Arduino.h>
#include <WiFi.h>
#include <WebServer.h>
#include <ESPmDNS.h>
#include <Preferences.h>
#include <ModbusMaster.h>
#include <PubSubClient.h>
#include <HardwareSerial.h>
#include <math.h>
#include <string.h>

// ---------------- PIN ----------------
#define RXD2       16      // RX2  <- RO MAX485
#define TXD2       17      // TX2  -> DI MAX485
#define MAX485_DE  4       // DE + RE dijumper
#define BOOT_BTN   0       // tombol BOOT di DevKit V1

// ---------------- AP SETUP ----------------
const char* AP_SSID = "HD430S-Setup";
const char* AP_PASS = "12345678";          // minimal 8 karakter, ganti sesuai kebutuhan
const unsigned long AP_FALLBACK_MS = 120000;

// ---------------- SCAN ----------------
#define MAX_SCAN   250
#define MAX_CHUNK  50

// =================================================================
// KONFIGURASI (disimpan di Preferences / NVS)
// =================================================================

struct Config {
  // WiFi
  String ssid, pass, hostname;
  bool   useStatic;
  String ip, gw, sn, dns;
  // MQTT
  bool     mqttEn;
  String   mqttHost, mqttUser, mqttPass, mqttCid, mqttTopic;
  uint16_t mqttPort;
  uint32_t mqttInterval;   // detik
  bool     mqttRetain;
  // Modbus
  uint8_t  slave;
  uint32_t baud;
  uint8_t  fc;             // 3 atau 4
  bool     swap;           // Float32 word swap
  uint32_t pollMs;
} cfg;

enum RegType : uint8_t { T_F32 = 0, T_U16 = 1, T_I16 = 2, T_U32 = 3 };

struct Item {
  const char* key;
  const char* label;
  const char* unit;
  int32_t     reg;         // -1 = nonaktif
  uint8_t     type;
  float       value;
  bool        valid;
};

// Default dari program lama. Register flow belum diketahui -> nonaktif (-1),
// isi lewat web setelah dicari dengan fitur Scan.
Item items[] = {
  {"empty_height",    "Empty Height",       "m",    5,  T_F32, NAN, false},
  {"water_level",     "Water Level",        "m",    7,  T_F32, NAN, false},
  {"flow_velocity",   "Flow Velocity",      "m/s",  -1, T_F32, NAN, false},
  {"instant_flow",    "Instantaneous Flow", "m3/s", -1, T_F32, NAN, false},
  {"cumulative_flow", "Cumulative Flow",    "m3",   -1, T_F32, NAN, false},
  {"flow_signal",     "Flow Signal",        "",     19, T_F32, NAN, false},
  {"level_signal",    "Water Level Signal", "",     21, T_F32, NAN, false},
};
const uint8_t ITEM_COUNT = sizeof(items) / sizeof(items[0]);

// =================================================================
// OBJECT
// =================================================================

Preferences    prefs;
HardwareSerial RS485Serial(2);
ModbusMaster   node;
WebServer      server(80);
WiFiClient     netClient;
PubSubClient   mqtt(netClient);

char mqttHostBuf[65] = "";   // PubSubClient menyimpan pointer host, jadi pakai buffer tetap

// =================================================================
// STATUS RUNTIME
// =================================================================

bool apActive = false;
bool wasConnected = false;
unsigned long lastStaOk = 0, lastStaRetry = 0, staOkSince = 0;

unsigned long lastMbMs = 0;
uint8_t  lastMbErr = 0;
bool     modbusOk = false;
unsigned long lastCycleDone = 0;

bool     polling = false;
uint8_t  pollIdx = 0;
uint8_t  cycleOk = 0, cycleErr = 0;
unsigned long lastPollStart = 0;
bool     newData = false;

unsigned long lastMqttTry = 0, lastPublish = 0;
uint32_t publishCount = 0;

unsigned long restartAt = 0;
unsigned long btnDown = 0;

struct ScanJob {
  bool     running = false;
  uint8_t  fc = 4;
  uint16_t start = 0, end = 0, chunk = 10;
  uint32_t pos = 0;
  bool     single = false;
  uint32_t singleEnd = 0;
  uint8_t  lastErr = 0;
  uint16_t val[MAX_SCAN];
  bool     ok[MAX_SCAN];
} scan;

// =================================================================
// WEB PAGE (disimpan di flash)
// =================================================================

const char INDEX_HTML[] PROGMEM = R"rawliteral(
<!DOCTYPE html>
<html lang="id">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>HD430S</title>
<style>
body{font-family:Arial,sans-serif;margin:0;padding:10px;max-width:900px;margin:auto;font-size:14px}
h1{font-size:20px}h2{font-size:16px;border-bottom:1px solid #ccc;padding-bottom:4px;margin-top:24px}
nav a{margin-right:10px}
table{border-collapse:collapse;width:100%}
td,th{border:1px solid #ccc;padding:4px 6px;text-align:left}
input,select{padding:4px;width:180px}
input[type=checkbox]{width:auto}
button{padding:6px 12px;margin:6px 4px 0 0}
.f div{margin:6px 0}.f label{display:inline-block;width:170px}
.ok{color:green}.bad{color:red}.hit{background:#ff9}
#scanBox{max-height:400px;overflow:auto}
</style>
</head>
<body>
<h1>HD430S Modbus Monitor</h1>
<div id="st">Memuat...</div>
<nav><a href="#data">Data</a><a href="#scan">Scan</a><a href="#reg">Register</a><a href="#mqtt">MQTT</a><a href="#wifi">WiFi</a><a href="#sys">Sistem</a></nav>

<h2 id="data">Data Sensor</h2>
<table id="vals"></table>
<small id="upd"></small>

<h2 id="scan">Scan Register</h2>
<div class="f">
<div><label>Function code</label><select id="sFc"><option value="4">FC04 Input</option><option value="3">FC03 Holding</option></select></div>
<div><label>Address awal</label><input id="sStart" type="number" value="0"></div>
<div><label>Address akhir</label><input id="sEnd" type="number" value="100"></div>
<div><label>Chunk (1-50)</label><input id="sChunk" type="number" value="10"></div>
</div>
<button onclick="scanStart()">Mulai Scan</button><button onclick="post('/api/scan/stop',{})">Stop</button>
<span id="sMsg"></span>
<p>Cari nilai: <input id="sFind" type="number" step="any" oninput="renderScan()" placeholder="angka di layar alat">
toleransi % <input id="sTol" type="number" value="2" style="width:60px" oninput="renderScan()">
<label><input type="checkbox" id="sOnly" onchange="renderScan()"> hanya yang cocok</label></p>
<div id="scanBox"><table><thead><tr><th>Addr</th><th>Dec</th><th>Hex</th><th>Int16</th><th>Float normal</th><th>Float swap</th></tr></thead><tbody id="sBody"></tbody></table></div>
<small>Float dihitung dari address ini + address berikutnya. Polling sensor berhenti selama scan.</small>

<h2 id="reg">Modbus &amp; Peta Register</h2>
<div class="f">
<div><label>Slave ID</label><input id="mbSlave" type="number"></div>
<div><label>Baudrate</label><select id="mbBaud"><option>2400</option><option>4800</option><option>9600</option><option>19200</option><option>38400</option><option>57600</option><option>115200</option></select></div>
<div><label>Function code</label><select id="mbFc"><option value="4">FC04 Input</option><option value="3">FC03 Holding</option></select></div>
<div><label>Interval baca (ms)</label><input id="mbPoll" type="number"></div>
<div><label>Float word swap</label><input id="mbSwap" type="checkbox"></div>
</div>
<table><thead><tr><th>Data</th><th>Address (kosong = nonaktif)</th><th>Tipe</th></tr></thead><tbody id="regBody"></tbody></table>
<button onclick="saveMb()">Simpan</button><span id="mbMsg"></span>

<h2 id="mqtt">MQTT</h2>
<div class="f">
<div><label>Aktif</label><input id="mqEn" type="checkbox"></div>
<div><label>Broker</label><input id="mqHost"></div>
<div><label>Port</label><input id="mqPort" type="number"></div>
<div><label>Username</label><input id="mqUser"></div>
<div><label>Password</label><input id="mqPass" type="password"></div>
<div><label>Client ID (kosong=otomatis)</label><input id="mqCid"></div>
<div><label>Topic</label><input id="mqTopic"></div>
<div><label>Interval kirim (detik)</label><input id="mqInt" type="number"></div>
<div><label>Retain</label><input id="mqRet" type="checkbox"></div>
</div>
<button onclick="saveMqtt()">Simpan</button><span id="mqMsg"></span>

<h2 id="wifi">WiFi &amp; IP</h2>
<div class="f">
<div><label>SSID</label><input id="wSsid" list="wList"><datalist id="wList"></datalist> <button onclick="wScan()">Cari WiFi</button></div>
<div><label>Password</label><input id="wPass" type="password"></div>
<div><label>Hostname</label><input id="wHost"> .local</div>
<div><label>IP statis</label><input id="wSt" type="checkbox"></div>
<div><label>IP address</label><input id="wIp" placeholder="192.168.1.50"></div>
<div><label>Gateway</label><input id="wGw" placeholder="192.168.1.1"></div>
<div><label>Subnet</label><input id="wSn" placeholder="255.255.255.0"></div>
<div><label>DNS</label><input id="wDns" placeholder="8.8.8.8"></div>
</div>
<button onclick="saveWifi()">Simpan &amp; Restart</button><span id="wMsg"></span>

<h2 id="sys">Sistem</h2>
<table id="sysT"></table>
<button onclick="if(confirm('Restart ESP?'))post('/api/restart',{})">Restart</button>
<button onclick="if(confirm('Hapus SEMUA pengaturan?'))post('/api/reset',{})">Reset Pengaturan</button>
<p><small>Tahan tombol BOOT 5 detik = hapus WiFi &amp; IP, kembali ke mode setup (192.168.4.1).</small></p>

<script>
const $=id=>document.getElementById(id);
const ERR={1:'illegal function',2:'illegal address',3:'illegal value',4:'slave failure',224:'slave ID salah',225:'function salah',226:'timeout',227:'CRC salah'};
const TYPES=['Float32','UInt16','Int16','UInt32'];
let SCAN=null,scanT=null;
function errTxt(c){return '0x'+c.toString(16).toUpperCase()+' '+(ERR[c]||'');}
function msg(id,t,ok){$(id).textContent=' '+t;$(id).className=ok?'ok':'bad';}
async function post(u,d){const r=await fetch(u,{method:'POST',body:new URLSearchParams(d)});const t=await r.text();if(!r.ok)throw new Error(t);return t;}
function fmt(v){return Math.abs(v)>=1000?v.toFixed(1):v.toFixed(3);}

async function loadData(){
 try{
  const d=await(await fetch('/api/data')).json();
  $('vals').innerHTML=d.items.map(i=>'<tr><td>'+i.label+'</td><td><b>'+(i.reg<0?'nonaktif':(i.v===null?'ERROR':fmt(i.v)))+'</b> '+i.unit+'</td></tr>').join('');
  $('upd').textContent=d.mb.scan?'Scan berjalan, polling dijeda':(d.mb.age>=0?'Update '+d.mb.age+' detik lalu':'Belum ada data');
  const w=d.wifi.conn?'WiFi: '+d.wifi.ssid+' ('+d.wifi.ip+', '+d.wifi.rssi+' dBm)':(d.wifi.ssid?'WiFi: mencoba konek ke '+d.wifi.ssid:'WiFi: belum diatur');
  $('st').innerHTML='<span class="'+(d.wifi.conn?'ok':'bad')+'">'+w+'</span> | '+
   (d.mqtt.en?'<span class="'+(d.mqtt.conn?'ok':'bad')+'">MQTT '+(d.mqtt.conn?'terhubung':'putus (rc '+d.mqtt.rc+')')+'</span>':'MQTT nonaktif')+' | '+
   '<span class="'+(d.mb.ok?'ok':'bad')+'">Modbus '+(d.mb.ok?'OK':(d.mb.err?errTxt(d.mb.err):'-'))+'</span>'+
   (d.wifi.ap?' | AP setup aktif ('+d.wifi.ap_ip+')':'');
  $('sysT').innerHTML=[['Uptime',d.up+' detik'],['Free heap',d.heap+' byte'],['IP WiFi',d.wifi.ip],['Hostname',d.wifi.host+'.local'],
   ['MQTT terkirim',d.mqtt.sent],['Modbus sukses/gagal',d.mb.okc+' / '+d.mb.errc]].map(r=>'<tr><td>'+r[0]+'</td><td>'+r[1]+'</td></tr>').join('');
 }catch(e){$('st').innerHTML='<span class="bad">Tidak terhubung ke ESP</span>';}
 setTimeout(loadData,2000);
}

async function loadCfg(){
 const c=await(await fetch('/api/config')).json();
 $('mbSlave').value=c.mb.slave;$('mbBaud').value=c.mb.baud;$('mbFc').value=c.mb.fc;$('mbPoll').value=c.mb.poll;$('mbSwap').checked=c.mb.swap;
 $('regBody').innerHTML=c.items.map((it,i)=>'<tr><td>'+it.label+'</td><td><input id="r'+i+'" type="number" value="'+(it.reg<0?'':it.reg)+'"></td><td><select id="t'+i+'">'+
  TYPES.map((t,k)=>'<option value="'+k+'"'+(k==it.type?' selected':'')+'>'+t+'</option>').join('')+'</select></td></tr>').join('');
 $('regBody').dataset.n=c.items.length;
 $('mqEn').checked=c.mqtt.en;$('mqHost').value=c.mqtt.host;$('mqPort').value=c.mqtt.port;$('mqUser').value=c.mqtt.user;
 $('mqPass').placeholder=c.mqtt.has_pass?'(tersimpan)':'';$('mqCid').value=c.mqtt.cid;$('mqTopic').value=c.mqtt.topic;$('mqInt').value=c.mqtt.int;$('mqRet').checked=c.mqtt.retain;
 $('wSsid').value=c.wifi.ssid;$('wPass').placeholder=c.wifi.has_pass?'(tersimpan)':'';$('wHost').value=c.wifi.host;$('wSt').checked=c.wifi.static;
 $('wIp').value=c.wifi.ip;$('wGw').value=c.wifi.gw;$('wSn').value=c.wifi.sn;$('wDns').value=c.wifi.dns;
}

async function saveMb(){
 const d={slave:$('mbSlave').value,baud:$('mbBaud').value,fc:$('mbFc').value,poll:$('mbPoll').value,swap:$('mbSwap').checked?1:0};
 for(let i=0;i<+$('regBody').dataset.n;i++){d['r'+i]=$('r'+i).value;d['t'+i]=$('t'+i).value;}
 try{await post('/api/modbus',d);msg('mbMsg','Tersimpan',true);}catch(e){msg('mbMsg',e.message,false);}
}
async function saveMqtt(){
 const d={en:$('mqEn').checked?1:0,host:$('mqHost').value,port:$('mqPort').value,user:$('mqUser').value,pass:$('mqPass').value,
  cid:$('mqCid').value,topic:$('mqTopic').value,int:$('mqInt').value,retain:$('mqRet').checked?1:0};
 try{await post('/api/mqtt',d);msg('mqMsg','Tersimpan',true);$('mqPass').value='';}catch(e){msg('mqMsg',e.message,false);}
}
async function saveWifi(){
 const st=$('wSt').checked;
 const go=st?'http://'+$('wIp').value:'http://'+$('wHost').value+'.local (atau cek IP di router)';
 if(!confirm('ESP akan restart dan konek ke "'+$('wSsid').value+'".\nSetelah itu buka: '+go))return;
 const d={ssid:$('wSsid').value,pass:$('wPass').value,host:$('wHost').value,static:st?1:0,ip:$('wIp').value,gw:$('wGw').value,sn:$('wSn').value,dns:$('wDns').value};
 try{await post('/api/wifi',d);msg('wMsg','Tersimpan, ESP restart... buka '+go,true);}catch(e){msg('wMsg',e.message,false);}
}
async function wScan(){
 msg('wMsg','Mencari WiFi...',true);
 try{const l=await(await fetch('/api/wifiscan')).json();
  $('wList').innerHTML=l.map(n=>'<option value="'+n.s.replace(/"/g,'&quot;')+'">'+n.r+' dBm</option>').join('');
  msg('wMsg',l.length+' jaringan ditemukan, klik kolom SSID',true);}catch(e){msg('wMsg','Gagal scan WiFi',false);}
}

async function scanStart(){
 try{await post('/api/scan/start',{fc:$('sFc').value,start:$('sStart').value,end:$('sEnd').value,chunk:$('sChunk').value});pollScan();}
 catch(e){msg('sMsg',e.message,false);}
}
async function pollScan(){
 clearTimeout(scanT);
 try{
  const s=await(await fetch('/api/scan')).json();SCAN=s;renderScan();
  if(s.running){msg('sMsg','Membaca '+s.done+'/'+s.total,true);scanT=setTimeout(pollScan,800);}
  else if(s.total){const n=s.v.filter(x=>x!==null).length;msg('sMsg','Selesai: '+n+' terbaca, '+(s.v.length-n)+' error'+(s.err?' (terakhir '+errTxt(s.err)+')':''),n>0);}
 }catch(e){scanT=setTimeout(pollScan,1500);}
}
function f32(h,l){const d=new DataView(new ArrayBuffer(4));d.setUint16(0,h);d.setUint16(2,l);return d.getFloat32(0);}
function ff(x){if(!isFinite(x))return '-';const a=Math.abs(x);return (a&&(a<1e-4||a>1e7))?x.toExponential(3):String(+x.toFixed(4));}
function renderScan(){
 const s=SCAN;if(!s||!s.v)return;
 const tg=parseFloat($('sFind').value),tol=Math.abs(parseFloat($('sTol').value)||0)/100,only=$('sOnly').checked;
 const near=x=>!isNaN(tg)&&isFinite(x)&&(tg==0?Math.abs(x)<1e-6:Math.abs(x-tg)<=Math.abs(tg)*tol);
 let h='';
 for(let i=0;i<s.v.length;i++){
  const a=s.v[i],ad=s.start+i;
  if(a===null){if(!only)h+='<tr class="bad"><td>'+ad+'</td><td colspan="5">error</td></tr>';continue;}
  const b=(i+1<s.v.length)?s.v[i+1]:null,i16=a>32767?a-65536:a;
  const n=b===null?NaN:f32(a,b),w=b===null?NaN:f32(b,a);
  const hit=near(a)||near(i16)||near(n)||near(w);
  if(only&&!hit)continue;
  h+='<tr'+(hit?' class="hit"':'')+'><td>'+ad+'</td><td>'+a+'</td><td>0x'+a.toString(16).toUpperCase().padStart(4,'0')+'</td><td>'+i16+'</td><td>'+ff(n)+'</td><td>'+ff(w)+'</td></tr>';
 }
 $('sBody').innerHTML=h;
}

loadData();loadCfg();pollScan();
</script>
</body>
</html>
)rawliteral";

// =================================================================
// UTIL
// =================================================================

String jsonEsc(const String& s) {
  String o;
  o.reserve(s.length() + 4);
  for (size_t i = 0; i < s.length(); i++) {
    char c = s[i];
    if (c == '"' || c == '\\') { o += '\\'; o += c; }
    else if ((uint8_t)c < 0x20) { char b[8]; snprintf(b, sizeof(b), "\\u%04x", c); o += b; }
    else o += c;
  }
  return o;
}

String jStr(const String& s) { return "\"" + jsonEsc(s) + "\""; }
const char* jBool(bool b) { return b ? "true" : "false"; }

String jNum(float v, bool valid) {
  if (!valid || !isfinite(v)) return "null";
  return String(v, 4);
}

String chipId() {
  uint64_t mac = ESP.getEfuseMac();
  char b[13];
  snprintf(b, sizeof(b), "%04X%08X", (uint16_t)(mac >> 32), (uint32_t)mac);
  return String(b);
}

String cleanHostname(String h) {
  h.toLowerCase();
  String o;
  for (size_t i = 0; i < h.length() && o.length() < 32; i++) {
    char c = h[i];
    if ((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-') o += c;
  }
  if (o.length() == 0) o = "hd430s";
  return o;
}

void sendErr(const char* m) { server.send(400, "text/plain", m); }

// =================================================================
// SIMPAN / MUAT KONFIGURASI
// =================================================================

void loadConfig() {
  prefs.begin("hd430s", false);
  cfg.ssid      = prefs.getString("ssid", "");
  cfg.pass      = prefs.getString("pass", "");
  cfg.hostname  = prefs.getString("host", "hd430s");
  cfg.useStatic = prefs.getBool("st", false);
  cfg.ip        = prefs.getString("ip", "");
  cfg.gw        = prefs.getString("gw", "");
  cfg.sn        = prefs.getString("sn", "255.255.255.0");
  cfg.dns       = prefs.getString("dns", "8.8.8.8");

  cfg.mqttEn       = prefs.getBool("mqEn", false);
  cfg.mqttHost     = prefs.getString("mqHost", "");
  cfg.mqttPort     = prefs.getUShort("mqPort", 1883);
  cfg.mqttUser     = prefs.getString("mqUser", "");
  cfg.mqttPass     = prefs.getString("mqPass", "");
  cfg.mqttCid      = prefs.getString("mqCid", "");
  cfg.mqttTopic    = prefs.getString("mqTopic", "hd430s/data");
  cfg.mqttInterval = prefs.getUInt("mqInt", 10);
  cfg.mqttRetain   = prefs.getBool("mqRet", false);

  cfg.slave  = prefs.getUChar("mbSlave", 1);
  cfg.baud   = prefs.getUInt("mbBaud", 9600);
  cfg.fc     = prefs.getUChar("mbFc", 4);
  cfg.swap   = prefs.getBool("mbSwap", true);
  cfg.pollMs = prefs.getUInt("mbPoll", 2000);

  for (uint8_t i = 0; i < ITEM_COUNT; i++) {
    String k = "r" + String(i);
    items[i].reg = prefs.getInt(k.c_str(), items[i].reg);
    k = "t" + String(i);
    items[i].type = prefs.getUChar(k.c_str(), items[i].type);
  }
  prefs.end();
}

void saveWifiConfig() {
  prefs.begin("hd430s", false);
  prefs.putString("ssid", cfg.ssid);
  prefs.putString("pass", cfg.pass);
  prefs.putString("host", cfg.hostname);
  prefs.putBool("st", cfg.useStatic);
  prefs.putString("ip", cfg.ip);
  prefs.putString("gw", cfg.gw);
  prefs.putString("sn", cfg.sn);
  prefs.putString("dns", cfg.dns);
  prefs.end();
}

void saveMqttConfig() {
  prefs.begin("hd430s", false);
  prefs.putBool("mqEn", cfg.mqttEn);
  prefs.putString("mqHost", cfg.mqttHost);
  prefs.putUShort("mqPort", cfg.mqttPort);
  prefs.putString("mqUser", cfg.mqttUser);
  prefs.putString("mqPass", cfg.mqttPass);
  prefs.putString("mqCid", cfg.mqttCid);
  prefs.putString("mqTopic", cfg.mqttTopic);
  prefs.putUInt("mqInt", cfg.mqttInterval);
  prefs.putBool("mqRet", cfg.mqttRetain);
  prefs.end();
}

void saveModbusConfig() {
  prefs.begin("hd430s", false);
  prefs.putUChar("mbSlave", cfg.slave);
  prefs.putUInt("mbBaud", cfg.baud);
  prefs.putUChar("mbFc", cfg.fc);
  prefs.putBool("mbSwap", cfg.swap);
  prefs.putUInt("mbPoll", cfg.pollMs);
  for (uint8_t i = 0; i < ITEM_COUNT; i++) {
    String k = "r" + String(i);
    prefs.putInt(k.c_str(), items[i].reg);
    k = "t" + String(i);
    prefs.putUChar(k.c_str(), items[i].type);
  }
  prefs.end();
}

void clearNetworkConfig() {
  prefs.begin("hd430s", false);
  const char* keys[] = {"ssid", "pass", "st", "ip", "gw", "sn", "dns"};
  for (auto k : keys) prefs.remove(k);
  prefs.end();
}

// =================================================================
// MODBUS
// =================================================================

void preTransmission()  { digitalWrite(MAX485_DE, HIGH); }
void postTransmission() { digitalWrite(MAX485_DE, LOW); }

bool serialStarted = false;

void modbusBegin() {
  if (serialStarted) RS485Serial.end();
  RS485Serial.begin(cfg.baud, SERIAL_8N1, RXD2, TXD2);
  serialStarted = true;
  node.begin(cfg.slave, RS485Serial);
  node.preTransmission(preTransmission);
  node.postTransmission(postTransmission);
}

uint8_t mbRead(uint8_t fc, uint16_t addr, uint16_t count) {
  uint8_t r = (fc == 3) ? node.readHoldingRegisters(addr, count)
                        : node.readInputRegisters(addr, count);
  lastMbMs = millis();
  return r;
}

uint32_t join32(uint16_t a, uint16_t b) {
  // a = register address, b = address+1 (sama seperti decodeFloat di kode lama)
  return cfg.swap ? (((uint32_t)b << 16) | a) : (((uint32_t)a << 16) | b);
}

float decodeValue(uint8_t type, uint16_t a, uint16_t b) {
  switch (type) {
    case T_U16: return (float)a;
    case T_I16: return (float)(int16_t)a;
    case T_U32: return (float)join32(a, b);
    default: {
      uint32_t raw = join32(a, b);
      float v;
      memcpy(&v, &raw, sizeof(v));
      return v;
    }
  }
}

// Satu transaksi Modbus per panggilan, supaya web tetap responsif
void modbusPollStep() {
  if (scan.running) return;
  if (millis() - lastMbMs < 20) return;     // jeda antar frame

  if (!polling) {
    if (millis() - lastPollStart < cfg.pollMs) return;
    polling = true;
    pollIdx = 0;
    cycleOk = cycleErr = 0;
    lastPollStart = millis();
  }

  while (pollIdx < ITEM_COUNT && items[pollIdx].reg < 0) {
    items[pollIdx].valid = false;
    pollIdx++;
  }

  if (pollIdx >= ITEM_COUNT) {
    polling = false;
    modbusOk = (cycleOk > 0 && cycleErr == 0);
    lastCycleDone = millis();
    newData = true;
    return;
  }

  Item& it = items[pollIdx];
  uint8_t n = (it.type == T_F32 || it.type == T_U32) ? 2 : 1;
  uint8_t r = mbRead(cfg.fc, (uint16_t)it.reg, n);

  if (r == node.ku8MBSuccess) {
    uint16_t a = node.getResponseBuffer(0);
    uint16_t b = (n == 2) ? node.getResponseBuffer(1) : 0;
    it.value = decodeValue(it.type, a, b);
    it.valid = isfinite(it.value);
    cycleOk++;
  } else {
    it.valid = false;
    lastMbErr = r;
    cycleErr++;
  }
  pollIdx++;
}

void scanStep() {
  if (!scan.running) return;
  if (millis() - lastMbMs < 20) return;

  if (scan.pos > scan.end) {
    scan.running = false;
    Serial.println("Scan selesai");
    return;
  }

  if (!scan.single) {
    uint16_t count = min((uint32_t)scan.chunk, (uint32_t)(scan.end - scan.pos + 1));
    uint8_t r = mbRead(scan.fc, scan.pos, count);
    if (r == node.ku8MBSuccess) {
      for (uint16_t i = 0; i < count; i++) {
        uint32_t idx = scan.pos - scan.start + i;
        scan.val[idx] = node.getResponseBuffer(i);
        scan.ok[idx] = true;
      }
      scan.pos += count;
    } else {
      // blok gagal -> baca satu per satu
      scan.lastErr = r;
      scan.single = true;
      scan.singleEnd = scan.pos + count - 1;
    }
  } else {
    uint32_t idx = scan.pos - scan.start;
    uint8_t r = mbRead(scan.fc, scan.pos, 1);
    if (r == node.ku8MBSuccess) {
      scan.val[idx] = node.getResponseBuffer(0);
      scan.ok[idx] = true;
    } else {
      scan.ok[idx] = false;
      scan.lastErr = r;
    }
    scan.pos++;
    if (scan.pos > scan.singleEnd) scan.single = false;
  }
}

// =================================================================
// WIFI
// =================================================================

void applyStaticIP() {
  if (!cfg.useStatic) return;
  IPAddress ip, gw, sn, dns;
  if (ip.fromString(cfg.ip) && gw.fromString(cfg.gw) && sn.fromString(cfg.sn)) {
    if (!dns.fromString(cfg.dns)) dns = gw;
    WiFi.config(ip, gw, sn, dns);
  }
}

void staBegin() {
  WiFi.disconnect();
  applyStaticIP();
  WiFi.begin(cfg.ssid.c_str(), cfg.pass.c_str());
}

void startAP() {
  if (apActive) return;
  WiFi.mode(WIFI_AP_STA);
  WiFi.softAPConfig(IPAddress(192, 168, 4, 1), IPAddress(192, 168, 4, 1), IPAddress(255, 255, 255, 0));
  WiFi.softAP(AP_SSID, AP_PASS);
  apActive = true;
  Serial.printf("AP setup aktif: %s  ->  http://192.168.4.1\n", AP_SSID);
}

void stopAP() {
  if (!apActive) return;
  WiFi.softAPdisconnect(true);
  WiFi.mode(WIFI_STA);
  apActive = false;
  Serial.println("AP setup dimatikan");
}

void startSTA() {
  WiFi.setHostname(cfg.hostname.c_str());
  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(true);
  staBegin();
  lastStaOk = lastStaRetry = millis();
  Serial.printf("Konek ke WiFi: %s\n", cfg.ssid.c_str());
}

void wifiLoop() {
  if (cfg.ssid.length() == 0) return;        // belum ada WiFi -> AP saja
  unsigned long now = millis();

  if (WiFi.status() == WL_CONNECTED) {
    lastStaOk = now;
    if (!wasConnected) {
      wasConnected = true;
      staOkSince = now;
      Serial.printf("WiFi tersambung, IP: %s\n", WiFi.localIP().toString().c_str());
      MDNS.end();
      if (MDNS.begin(cfg.hostname.c_str())) MDNS.addService("http", "tcp", 80);
    }
    if (apActive && now - staOkSince > 30000) stopAP();
  } else {
    if (wasConnected) {
      wasConnected = false;
      Serial.println("WiFi terputus, mencoba ulang...");
    }
    if (!apActive && now - lastStaOk > AP_FALLBACK_MS) startAP();
    unsigned long gap = apActive ? 60000 : 20000;   // saat AP aktif, retry lebih jarang
    if (now - lastStaRetry > gap) {
      lastStaRetry = now;
      staBegin();
    }
  }
}

// =================================================================
// MQTT
// =================================================================

void mqttApply() {
  mqtt.disconnect();
  strncpy(mqttHostBuf, cfg.mqttHost.c_str(), sizeof(mqttHostBuf) - 1);
  mqttHostBuf[sizeof(mqttHostBuf) - 1] = 0;
  mqtt.setServer(mqttHostBuf, cfg.mqttPort);
  mqtt.setBufferSize(768);
  mqtt.setSocketTimeout(3);
  lastMqttTry = 0;
}

String buildPayload() {
  String j;
  j.reserve(400);
  j += "{";
  for (uint8_t i = 0; i < ITEM_COUNT; i++) {
    if (items[i].reg < 0) continue;
    j += "\"";
    j += items[i].key;
    j += "\":";
    j += jNum(items[i].value, items[i].valid);
    j += ",";
  }
  j += "\"modbus_ok\":";
  j += jBool(modbusOk);
  j += ",\"rssi\":";
  j += String(WiFi.RSSI());
  j += ",\"uptime\":";
  j += String(millis() / 1000);
  j += "}";
  return j;
}

void mqttLoop() {
  if (!cfg.mqttEn || cfg.mqttHost.length() == 0) {
    if (mqtt.connected()) mqtt.disconnect();
    return;
  }
  if (WiFi.status() != WL_CONNECTED) return;

  String statusTopic = cfg.mqttTopic + "/status";

  if (!mqtt.connected()) {
    if (lastMqttTry != 0 && millis() - lastMqttTry < 5000) return;
    lastMqttTry = millis();
    String cid = cfg.mqttCid.length() ? cfg.mqttCid : ("hd430s-" + chipId());
    bool ok;
    if (cfg.mqttUser.length())
      ok = mqtt.connect(cid.c_str(), cfg.mqttUser.c_str(), cfg.mqttPass.c_str(),
                        statusTopic.c_str(), 0, true, "offline");
    else
      ok = mqtt.connect(cid.c_str(), statusTopic.c_str(), 0, true, "offline");

    if (ok) {
      mqtt.publish(statusTopic.c_str(), "online", true);
      Serial.println("MQTT terhubung");
    } else {
      Serial.printf("MQTT gagal, rc=%d\n", mqtt.state());
    }
    return;
  }

  mqtt.loop();

  if (newData && millis() - lastPublish >= cfg.mqttInterval * 1000UL) {
    String p = buildPayload();
    if (mqtt.publish(cfg.mqttTopic.c_str(), p.c_str(), cfg.mqttRetain)) {
      publishCount++;
      lastPublish = millis();
      newData = false;
    }
  }
}

// =================================================================
// WEB HANDLER
// =================================================================

void handleRoot() {
  server.send_P(200, "text/html", INDEX_HTML);
}

void handleData() {
  bool conn = WiFi.status() == WL_CONNECTED;
  String j;
  j.reserve(1400);
  j += "{\"items\":[";
  for (uint8_t i = 0; i < ITEM_COUNT; i++) {
    if (i) j += ",";
    j += "{\"key\":\"";  j += items[i].key;
    j += "\",\"label\":\""; j += items[i].label;
    j += "\",\"unit\":\"";  j += items[i].unit;
    j += "\",\"reg\":";     j += String(items[i].reg);
    j += ",\"v\":";         j += jNum(items[i].value, items[i].valid && items[i].reg >= 0);
    j += "}";
  }
  j += "],\"wifi\":{\"ssid\":"; j += jStr(cfg.ssid);
  j += ",\"conn\":";  j += jBool(conn);
  j += ",\"ip\":\"";  j += conn ? WiFi.localIP().toString() : String("-");
  j += "\",\"rssi\":"; j += String(conn ? WiFi.RSSI() : 0);
  j += ",\"ap\":";    j += jBool(apActive);
  j += ",\"ap_ip\":\""; j += WiFi.softAPIP().toString();
  j += "\",\"host\":"; j += jStr(cfg.hostname);
  j += "},\"mqtt\":{\"en\":"; j += jBool(cfg.mqttEn);
  j += ",\"conn\":"; j += jBool(mqtt.connected());
  j += ",\"rc\":";   j += String(mqtt.state());
  j += ",\"sent\":"; j += String(publishCount);
  j += "},\"mb\":{\"ok\":"; j += jBool(modbusOk);
  j += ",\"err\":";  j += String(lastMbErr);
  j += ",\"okc\":";  j += String(cycleOk);
  j += ",\"errc\":"; j += String(cycleErr);
  j += ",\"age\":";  j += lastCycleDone ? String((millis() - lastCycleDone) / 1000) : String(-1);
  j += ",\"scan\":"; j += jBool(scan.running);
  j += "},\"up\":";  j += String(millis() / 1000);
  j += ",\"heap\":"; j += String(ESP.getFreeHeap());
  j += "}";
  server.sendHeader("Cache-Control", "no-store");
  server.send(200, "application/json", j);
}

void handleConfig() {
  String j;
  j.reserve(1200);
  j += "{\"wifi\":{\"ssid\":"; j += jStr(cfg.ssid);
  j += ",\"has_pass\":"; j += jBool(cfg.pass.length() > 0);
  j += ",\"host\":";     j += jStr(cfg.hostname);
  j += ",\"static\":";   j += jBool(cfg.useStatic);
  j += ",\"ip\":";  j += jStr(cfg.ip);
  j += ",\"gw\":";  j += jStr(cfg.gw);
  j += ",\"sn\":";  j += jStr(cfg.sn);
  j += ",\"dns\":"; j += jStr(cfg.dns);
  j += "},\"mqtt\":{\"en\":"; j += jBool(cfg.mqttEn);
  j += ",\"host\":"; j += jStr(cfg.mqttHost);
  j += ",\"port\":"; j += String(cfg.mqttPort);
  j += ",\"user\":"; j += jStr(cfg.mqttUser);
  j += ",\"has_pass\":"; j += jBool(cfg.mqttPass.length() > 0);
  j += ",\"cid\":";   j += jStr(cfg.mqttCid);
  j += ",\"topic\":"; j += jStr(cfg.mqttTopic);
  j += ",\"int\":";   j += String(cfg.mqttInterval);
  j += ",\"retain\":"; j += jBool(cfg.mqttRetain);
  j += "},\"mb\":{\"slave\":"; j += String(cfg.slave);
  j += ",\"baud\":"; j += String(cfg.baud);
  j += ",\"fc\":";   j += String(cfg.fc);
  j += ",\"swap\":"; j += jBool(cfg.swap);
  j += ",\"poll\":"; j += String(cfg.pollMs);
  j += "},\"items\":[";
  for (uint8_t i = 0; i < ITEM_COUNT; i++) {
    if (i) j += ",";
    j += "{\"label\":\""; j += items[i].label;
    j += "\",\"reg\":";   j += String(items[i].reg);
    j += ",\"type\":";    j += String(items[i].type);
    j += "}";
  }
  j += "]}";
  server.sendHeader("Cache-Control", "no-store");
  server.send(200, "application/json", j);
}

void handleSaveWifi() {
  String ssid = server.arg("ssid");
  ssid.trim();
  if (ssid.length() == 0 || ssid.length() > 32) return sendErr("SSID wajib diisi (maks 32 karakter)");

  String pass = server.arg("pass");
  if (pass.length() == 0 && ssid == cfg.ssid) pass = cfg.pass;   // kosong = pakai password lama
  if (pass.length() > 0 && pass.length() < 8) return sendErr("Password WiFi minimal 8 karakter");

  bool st = server.arg("static") == "1";
  String ip = server.arg("ip"), gw = server.arg("gw"), sn = server.arg("sn"), dns = server.arg("dns");
  ip.trim(); gw.trim(); sn.trim(); dns.trim();
  if (st) {
    IPAddress a, b, c;
    if (!a.fromString(ip)) return sendErr("IP address tidak valid");
    if (!b.fromString(gw)) return sendErr("Gateway tidak valid");
    if (!c.fromString(sn)) return sendErr("Subnet tidak valid");
    if (dns.length()) { IPAddress d; if (!d.fromString(dns)) return sendErr("DNS tidak valid"); }
  }

  cfg.ssid = ssid;
  cfg.pass = pass;
  cfg.hostname = cleanHostname(server.arg("host"));
  cfg.useStatic = st;
  cfg.ip = ip; cfg.gw = gw; cfg.sn = sn; cfg.dns = dns;
  saveWifiConfig();

  server.send(200, "text/plain", "OK");
  restartAt = millis() + 1500;
}

void handleSaveMqtt() {
  String host = server.arg("host");
  String topic = server.arg("topic");
  host.trim(); topic.trim();
  bool en = server.arg("en") == "1";

  if (host.length() > 64) return sendErr("Broker maksimal 64 karakter");
  if (en && host.length() == 0) return sendErr("Broker wajib diisi");
  if (en && topic.length() == 0) return sendErr("Topic wajib diisi");
  if (topic.indexOf('#') >= 0 || topic.indexOf('+') >= 0) return sendErr("Topic publish tidak boleh berisi # atau +");

  long port = server.arg("port").toInt();
  if (port < 1 || port > 65535) port = 1883;
  long iv = server.arg("int").toInt();
  if (iv < 1) iv = 1;

  cfg.mqttEn = en;
  cfg.mqttHost = host;
  cfg.mqttPort = (uint16_t)port;
  cfg.mqttUser = server.arg("user");
  if (server.arg("pass").length()) cfg.mqttPass = server.arg("pass");
  if (cfg.mqttUser.length() == 0) cfg.mqttPass = "";          // tanpa username = tanpa password
  cfg.mqttCid = server.arg("cid");
  cfg.mqttTopic = topic;
  cfg.mqttInterval = (uint32_t)iv;
  cfg.mqttRetain = server.arg("retain") == "1";
  saveMqttConfig();
  mqttApply();

  server.send(200, "text/plain", "OK");
}

void handleSaveModbus() {
  long slave = server.arg("slave").toInt();
  if (slave < 1 || slave > 247) return sendErr("Slave ID harus 1-247");
  long baud = server.arg("baud").toInt();
  if (baud < 1200 || baud > 115200) return sendErr("Baudrate tidak valid");
  long fc = server.arg("fc").toInt();
  if (fc != 3 && fc != 4) fc = 4;
  long poll = server.arg("poll").toInt();
  if (poll < 500) poll = 500;

  for (uint8_t i = 0; i < ITEM_COUNT; i++) {
    String r = server.arg("r" + String(i));
    r.trim();
    if (r.length() == 0) {
      items[i].reg = -1;
    } else {
      long v = r.toInt();
      if (v < 0 || v > 65534) return sendErr("Address register harus 0-65534");
      items[i].reg = v;
    }
    long t = server.arg("t" + String(i)).toInt();
    items[i].type = (t >= 0 && t <= 3) ? (uint8_t)t : T_F32;
    items[i].valid = false;
  }

  cfg.slave = (uint8_t)slave;
  cfg.baud = (uint32_t)baud;
  cfg.fc = (uint8_t)fc;
  cfg.swap = server.arg("swap") == "1";
  cfg.pollMs = (uint32_t)poll;
  saveModbusConfig();

  polling = false;
  modbusBegin();
  server.send(200, "text/plain", "OK");
}

void handleScanStart() {
  long fc = server.arg("fc").toInt();
  long st = server.arg("start").toInt();
  long en = server.arg("end").toInt();
  long ch = server.arg("chunk").toInt();
  if (fc != 3 && fc != 4) fc = 4;
  if (st < 0 || en < st || en > 65535) return sendErr("Range address tidak valid");
  if (en - st + 1 > MAX_SCAN) return sendErr("Maksimal 250 register per scan");
  if (ch < 1) ch = 1;
  if (ch > MAX_CHUNK) ch = MAX_CHUNK;

  scan.fc = (uint8_t)fc;
  scan.start = (uint16_t)st;
  scan.end = (uint16_t)en;
  scan.chunk = (uint16_t)ch;
  scan.pos = (uint32_t)st;
  scan.single = false;
  scan.lastErr = 0;
  memset(scan.ok, 0, sizeof(scan.ok));
  polling = false;
  scan.running = true;
  Serial.printf("Scan FC%02ld %ld-%ld\n", fc, st, en);
  server.send(200, "text/plain", "OK");
}

void handleScanStop() {
  scan.running = false;
  server.send(200, "text/plain", "OK");
}

void handleScanData() {
  uint32_t total = (scan.end >= scan.start && (scan.pos > scan.start || scan.running))
                   ? (uint32_t)(scan.end - scan.start + 1) : 0;
  uint32_t done = (scan.pos > scan.start) ? (scan.pos - scan.start) : 0;
  if (done > total) done = total;

  String j;
  j.reserve(200 + done * 7);
  j += "{\"running\":"; j += jBool(scan.running);
  j += ",\"fc\":";     j += String(scan.fc);
  j += ",\"start\":";  j += String(scan.start);
  j += ",\"total\":";  j += String(total);
  j += ",\"done\":";   j += String(done);
  j += ",\"err\":";    j += String(scan.lastErr);
  j += ",\"v\":[";
  for (uint32_t i = 0; i < done; i++) {
    if (i) j += ",";
    j += scan.ok[i] ? String(scan.val[i]) : String("null");
  }
  j += "]}";
  server.sendHeader("Cache-Control", "no-store");
  server.send(200, "application/json", j);
}

void handleWifiScan() {
  int n = WiFi.scanNetworks();
  String j = "[";
  for (int i = 0; i < n; i++) {
    if (i) j += ",";
    j += "{\"s\":"; j += jStr(WiFi.SSID(i));
    j += ",\"r\":"; j += String(WiFi.RSSI(i));
    j += "}";
  }
  j += "]";
  WiFi.scanDelete();
  server.send(200, "application/json", j);
}

void handleRestart() {
  server.send(200, "text/plain", "OK");
  restartAt = millis() + 1000;
}

void handleReset() {
  prefs.begin("hd430s", false);
  prefs.clear();
  prefs.end();
  server.send(200, "text/plain", "OK");
  restartAt = millis() + 1000;
}

void setupWeb() {
  server.on("/", HTTP_GET, handleRoot);
  server.on("/api/data", HTTP_GET, handleData);
  server.on("/api/config", HTTP_GET, handleConfig);
  server.on("/api/wifi", HTTP_POST, handleSaveWifi);
  server.on("/api/mqtt", HTTP_POST, handleSaveMqtt);
  server.on("/api/modbus", HTTP_POST, handleSaveModbus);
  server.on("/api/scan", HTTP_GET, handleScanData);
  server.on("/api/scan/start", HTTP_POST, handleScanStart);
  server.on("/api/scan/stop", HTTP_POST, handleScanStop);
  server.on("/api/wifiscan", HTTP_GET, handleWifiScan);
  server.on("/api/restart", HTTP_POST, handleRestart);
  server.on("/api/reset", HTTP_POST, handleReset);
  server.onNotFound([]() {
    if (apActive) {                                   // bantu HP yang membuka halaman lain
      server.sendHeader("Location", "http://192.168.4.1/");
      server.send(302, "text/plain", "");
    } else {
      server.send(404, "text/plain", "Not found");
    }
  });
  server.begin();
}

// =================================================================
// TOMBOL BOOT (tahan 5 detik = hapus WiFi)
// =================================================================

void buttonLoop() {
  if (digitalRead(BOOT_BTN) == LOW) {
    if (btnDown == 0) btnDown = millis();
    else if (millis() - btnDown > 5000) {
      Serial.println("Tombol BOOT ditahan: hapus WiFi & IP, restart...");
      clearNetworkConfig();
      delay(300);
      ESP.restart();
    }
  } else {
    btnDown = 0;
  }
}

// =================================================================
// SETUP & LOOP
// =================================================================

void setup() {
  Serial.begin(115200);
  delay(300);
  Serial.println("\n===== ESP32 HD430S WEB + MQTT =====");

  pinMode(MAX485_DE, OUTPUT);
  digitalWrite(MAX485_DE, LOW);
  pinMode(BOOT_BTN, INPUT_PULLUP);

  loadConfig();
  modbusBegin();

  WiFi.persistent(false);              // kredensial disimpan sendiri di Preferences
  if (cfg.ssid.length()) {
    startSTA();
  } else {
    startAP();
  }

  setupWeb();
  mqttApply();

  Serial.printf("Slave %u | Baud %u | FC%02u\n", cfg.slave, cfg.baud, cfg.fc);
}

void loop() {
  server.handleClient();
  wifiLoop();
  scanStep();
  modbusPollStep();
  mqttLoop();
  buttonLoop();

  if (restartAt && millis() > restartAt) {
    ESP.restart();
  }
  delay(2);
}
