#!/usr/bin/env python3
"""Web laptop untuk ESP32 HD430S dummy, satu file.

Cara pakai: klik dua kali file ini (atau: python web_laptop.py), lalu browser
membuka http://localhost:8080. Biarkan jendela hitamnya tetap terbuka.

Laptop boleh memakai jaringan mana pun yang punya internet. Semua perintah
lewat broker MQTT, tidak ada sambungan langsung ke ESP.
"""
import json
import socket
import ssl
import subprocess
import sys
import threading
import time
import uuid
import webbrowser
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# ================= YANG BISA DIUBAH =================
CONF = {
    "host": "mqtt.dpuair.jatimprov.info",
    "port": 8883,
    "user": "pusda",
    "pass": "pusdamqttadmin",
    "ctrl_base": "firos/jember/dummy",      # harus sama dengan CTRL_BASE di file .ino
    "web_port": 8080,
}
# ====================================================

try:
    import paho.mqtt.client as paho
    paho.CallbackAPIVersion
except (ImportError, AttributeError):
    print("Memasang pustaka paho-mqtt, hanya sekali...")
    if subprocess.call([sys.executable, "-m", "pip", "install", "-q", "paho-mqtt>=2.0,<3"]):
        input("Gagal memasang. Cek internet, atau jalankan: pip install paho-mqtt\nTekan Enter untuk keluar.")
        sys.exit(1)
    import paho.mqtt.client as paho

REPLY_TIMEOUT = 8       # detik menunggu balasan ESP
OPS = {"get", "set", "relay", "add", "del", "restart", "reset"}

lock = threading.RLock()
conn = {"ok": False, "msg": "menghubungkan..."}
devs = {}               # id ESP -> {"at", "dev", "slots", "nodes": {slot: {"cfg", "run"}}}
feeds = {}              # topic data -> {"raw", "at", "count"}
events = deque(maxlen=30)
waiting = {}            # id perintah -> [Event, balasan]
sub_mids = {}           # mid -> topic, untuk tahu topic mana yang ditolak broker
client = None


def log(text, ok=True):
    events.appendleft({"t": time.strftime("%H:%M:%S"), "text": text, "ok": ok})
    print(time.strftime("%H:%M:%S"), text, flush=True)


# ---------------------------------------------------------------- MQTT

def subscribe(topic):
    with lock:
        _, mid = client.subscribe(topic, 1)
        sub_mids[mid] = topic


def sync_feeds():
    """Ikuti topic data semua node, lepas topic yang tidak dipakai lagi."""
    with lock:
        want = {n["cfg"]["topic"] for d in devs.values() for n in d["nodes"].values()}
        for t in want - feeds.keys():
            feeds[t] = {"raw": None, "at": None, "count": 0}
            subscribe(t)
        for t in feeds.keys() - want:
            del feeds[t]
            client.unsubscribe(t)


def publish(topic, body):
    # retain=False: perintah lama tidak boleh dijalankan ulang saat ESP menyala
    client.publish(topic, json.dumps(body, separators=(",", ":")), qos=1, retain=False)


def on_connect(c, userdata, flags, reason, props):
    if reason.is_failure:
        conn.update(ok=False, msg=f"ditolak: {reason}")
        log(f"Broker menolak koneksi: {reason}", False)
        return
    conn.update(ok=True, msg="tersambung")
    log(f"Tersambung ke broker {CONF['host']}")
    subscribe(CONF["ctrl_base"] + "/+/state")
    subscribe(CONF["ctrl_base"] + "/+/node/+")
    for t in list(feeds):
        subscribe(t)
    publish(CONF["ctrl_base"] + "/all/cmd", {"op": "get"})      # siapa saja yang ada?


def on_connect_fail(c, userdata):
    e = sys.exc_info()[1]
    if isinstance(e, ssl.SSLCertVerificationError):
        why = f"sertifikat broker tidak cocok ({e.verify_message})"
    elif isinstance(e, socket.gaierror):
        why = "alamat broker tidak ditemukan, cek internet"
    else:
        why = str(e) or "tidak bisa dihubungi"
    if conn["msg"] != why:
        log(f"Gagal ke broker: {why}", False)
    conn.update(ok=False, msg=why)


def on_disconnect(c, userdata, flags, reason, props):
    if conn["ok"]:
        log(f"Koneksi broker putus: {reason}", False)
        conn.update(ok=False, msg="putus, mencoba lagi")


def on_subscribe(c, userdata, mid, reasons, props):
    with lock:
        topic = sub_mids.pop(mid, "?")
    if any(r.is_failure for r in reasons):
        log(f"Broker menolak subscribe ke {topic}. Akun ini tidak punya izin baca topic itu.", False)


def on_message(c, userdata, m):
    now = time.time()
    text = m.payload.decode("utf-8", "replace")
    base = CONF["ctrl_base"] + "/"

    if not m.topic.startswith(base):
        with lock:
            f = feeds.get(m.topic)
            if f:
                f.update(raw=text, at=now, count=f["count"] + 1)
        return

    part = m.topic[len(base):].split("/")
    try:
        msg = json.loads(text)
        with lock:
            d = devs.setdefault(part[0], {"at": now, "dev": None, "slots": [], "nodes": {}})
            if part[1:2] == ["node"]:
                msg["cfg"]["topic"], msg["cfg"]["items"], msg["run"]["why"]
                d["nodes"][int(part[2])] = {"cfg": msg["cfg"], "run": msg["run"]}
                return
            new = d["dev"] is None
            slots = [int(s) for s in msg["nodes"]]
            d.update(at=now, dev=msg["dev"], slots=slots)
            for s in [s for s in d["nodes"] if s not in slots]:
                del d["nodes"][s]
            w = waiting.get(msg.get("id"))
    except (ValueError, KeyError, TypeError, IndexError):
        return
    if new:
        log(f"ESP {part[0]} ditemukan, {len(slots)} node")
    sync_feeds()
    if w:
        w[1] = msg
        w[0].set()


def topic_owner(topic, dev, node):
    """Node lain yang sudah memakai topic ini, di ESP mana pun."""
    for did, d in devs.items():
        for slot, n in d["nodes"].items():
            if (did, slot) != (dev, node) and n["cfg"]["topic"] == topic:
                return f"{n['cfg']['name']} di ESP {did}"
    return None


def run_cmd(body):
    """Kirim perintah lalu tunggu balasan ESP."""
    def fail(msg):
        return {"ok": False, "msg": msg, "node": None}

    op, dev, node = body.get("op"), body.get("dev"), body.get("node")
    if op not in OPS:
        return fail("Perintah tidak dikenal")
    if not conn["ok"]:
        return fail("Laptop belum tersambung ke broker: " + conn["msg"])

    p = body.get("p")
    with lock:
        if dev not in devs:
            return fail("ESP tidak dikenal")
        if op in ("set", "add") and isinstance(p, dict) and "topic" in p:
            owner = topic_owner(p["topic"], dev, node if op == "set" else None)
            if owner:
                return fail(f"Topic sudah dipakai {owner}")

        cid = uuid.uuid4().hex[:8]
        out = {"id": cid, **{k: body[k] for k in ("op", "node", "p", "on") if k in body}}
        if len(json.dumps(out)) > 1900:     # buffer MQTT di ESP 2048 byte
            return fail("Perintah terlalu besar untuk ESP")
        cmd_topic = f"{CONF['ctrl_base']}/{dev}/cmd"
        slot = waiting[cid] = [threading.Event(), None]
    publish(cmd_topic, out)
    got = slot[0].wait(REPLY_TIMEOUT)
    with lock:
        waiting.pop(cid, None)

    if not got:
        r = fail(f"ESP {dev} tidak membalas dalam {REPLY_TIMEOUT} detik. Cek ESP menyala dan tersambung, "
                 f"dan akun broker boleh menulis ke {cmd_topic}")
    else:
        st = slot[1]
        r = {"ok": bool(st.get("ok")), "msg": str(st.get("msg") or "OK"), "node": st.get("node")}
    if op != "get" or not r["ok"]:
        log(f"ESP {dev}: {r['msg']}" if got else r["msg"], r["ok"])
    return r


# ---------------------------------------------------------------- WEB

def snapshot():
    now = time.time()

    def feed(topic):
        f = feeds.get(topic) or {"raw": None, "at": None, "count": 0}
        return {"topic": topic, "raw": f["raw"], "count": f["count"],
                "age": None if f["at"] is None else round(now - f["at"], 1)}

    with lock:
        return {
            "broker": dict(conn),
            "ctrl": CONF["ctrl_base"],
            "devs": [{"id": did, "age": round(now - d["at"], 1), "dev": d["dev"],
                      "nodes": [{"slot": s, **n, "data": feed(n["cfg"]["topic"])}
                                for s, n in sorted(d["nodes"].items())]}
                     for did, d in sorted(devs.items()) if d["dev"]],
            "events": list(events),
        }


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def reply(self, code, body, ctype="application/json"):
        raw = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype + "; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(raw)

    def local(self):
        # Tolak situs lain yang mencoba menumpang lewat browser Anda
        name = (self.headers.get("Host") or "").rsplit(":", 1)[0]
        if name in ("localhost", "127.0.0.1"):
            return True
        self.reply(403, {"ok": False, "msg": "Hanya bisa dibuka dari laptop ini"})
        return False

    def do_GET(self):
        if not self.local():
            return
        if self.path == "/":
            self.reply(200, PAGE.encode(), "text/html")
        elif self.path == "/api/state":
            self.reply(200, snapshot())
        else:
            self.reply(404, {"ok": False, "msg": "Tidak ada"})

    def do_POST(self):
        if not self.local():
            return
        if self.path != "/api/cmd" or self.headers.get("Content-Type") != "application/json":
            return self.reply(400, {"ok": False, "msg": "Permintaan tidak valid"})
        try:
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)))
        except ValueError:
            body = None
        if not isinstance(body, dict):
            return self.reply(400, {"ok": False, "msg": "JSON tidak valid"})
        self.reply(200, run_cmd(body))


def main(open_browser=True):
    global client
    client = paho.Client(paho.CallbackAPIVersion.VERSION2,
                         client_id="hd430s-laptop-" + uuid.uuid4().hex[:8])
    client.on_connect = on_connect
    client.on_connect_fail = on_connect_fail
    client.on_disconnect = on_disconnect
    client.on_subscribe = on_subscribe
    client.on_message = on_message
    client.reconnect_delay_set(2, 15)
    client.username_pw_set(CONF["user"], CONF["pass"])
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    tls.load_verify_locations(cadata=ROOT_CA)
    client.tls_set_context(tls)

    port = CONF["web_port"]
    try:
        web = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    except OSError as e:
        input(f"Port {port} tidak bisa dipakai ({e}).\nMungkin web ini sudah berjalan di jendela lain, "
              "atau ganti web_port di awal file.\nTekan Enter untuk keluar.")
        sys.exit(1)
    web.daemon_threads = True
    client.connect_async(CONF["host"], CONF["port"], keepalive=30)
    client.loop_start()
    url = f"http://localhost:{port}"
    print(f"Buka {url}   (tutup jendela ini untuk berhenti)", flush=True)
    if open_browser:
        webbrowser.open(url)
    try:
        web.serve_forever()
    except KeyboardInterrupt:
        pass
    client.disconnect()


# Root CA ISRG Root X1 (Let's Encrypt), sama dengan yang ada di ESP
ROOT_CA = """\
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
"""

PAGE = r"""<!DOCTYPE html>
<html lang="id">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Node HD430S dummy</title>
<link rel="icon" href="data:,">
<style>
:root {
  --mist: #dfe8ea; --board: #fff; --ink: #10282f; --soft: #52686f; --line: #c3d0d3;
  --water: #2a7f95; --deep: #155263; --red: #b9281f; --amber: #8f5200; --amber-bg: #fff0d6;
}
* { box-sizing: border-box; }
body {
  margin: 0; background: var(--mist); color: var(--ink); color-scheme: light;
  font: 15px/1.45 Bahnschrift, "DIN Alternate", "Segoe UI", system-ui, sans-serif;
  font-variant-numeric: tabular-nums;
}
header { display: flex; flex-wrap: wrap; gap: 4px 28px; align-items: baseline; padding: 18px 24px 14px; }
h1 { font-size: 22px; margin: 0; font-weight: 600; }
.stat::before {
  content: ""; display: inline-block; width: 9px; height: 9px; border-radius: 50%;
  margin-right: 7px; background: var(--soft);
}
.stat.ok::before { background: #1f8a55; }
.stat.bad { color: var(--red); }
.stat.bad::before { background: var(--red); }

#nodes { display: flex; flex-wrap: wrap; gap: 10px; padding: 0 24px 16px; max-width: 1240px; }
.tile {
  display: grid; grid-template-columns: 26px 1fr; gap: 2px 12px; text-align: left; width: 218px;
  padding: 10px 12px; border: 2px solid transparent; background: var(--board); color: var(--ink);
}
.tile[aria-pressed=true] { border-color: var(--deep); }
.tile .mini { grid-row: 1 / 4; width: 26px; height: 62px; }
.tile b { font-weight: 600; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.tile small { color: var(--soft); font-size: 13px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.tile .bad { color: var(--red); }
#add { width: 150px; border: 2px dashed #8ea2a8; background: transparent; }
#empty { margin: 0 24px 16px; background: var(--board); padding: 18px 22px; max-width: 74ch; }
#warn { margin: 0 24px 16px; background: var(--amber-bg); padding: 10px 14px; max-width: 1192px; }
dialog { border: 0; padding: 22px; width: min(460px, 92vw); color: var(--ink); }
dialog::backdrop { background: rgba(16, 40, 47, .55); }
dialog label.f { margin-bottom: 12px; }
#dErr { color: var(--red); margin: 0; min-height: 1.4em; }
[hidden] { display: none !important; }
main { display: grid; grid-template-columns: 320px minmax(0, 1fr); gap: 20px; padding: 0 24px 96px; align-items: start; max-width: 1240px; }
.live { background: var(--board); padding: 18px; }
@media (min-width: 901px) { .live { position: sticky; top: 14px; } }
.gauge { display: block; width: 100%; height: auto; }
.gauge text { font-size: 11px; fill: var(--ink); }
.gauge .big { font-size: 15px; font-weight: 600; }
#water { transition: y .6s ease, height .6s ease; }
#surface, #beam, #lvlText, #emptyText { transition: transform .6s ease; }
@media (prefers-reduced-motion: reduce) { .gauge * { transition: none !important; } }
dl { display: grid; grid-template-columns: 1fr auto; gap: 3px 12px; margin: 14px 0 0; }
dt { color: var(--soft); }
dd { margin: 0; text-align: right; font-weight: 600; }
dd.err { color: var(--red); }

form { background: var(--board); padding: 4px 22px 20px; min-width: 0; }
section { padding: 18px 0; border-bottom: 1px solid var(--line); }
section:last-child { border: 0; }
h2 { font-size: 17px; margin: 0 0 12px; font-weight: 600; }
.grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(200px, 1fr)); gap: 12px 18px; }
label.f { display: block; color: var(--soft); font-size: 13.5px; }
label.c { display: inline-flex; gap: 8px; align-items: center; }
.checks { display: flex; flex-wrap: wrap; gap: 8px 24px; margin-top: 14px; }
input:not([type=checkbox]), select {
  font: inherit; color: var(--ink); width: 100%; padding: 7px 9px; margin-top: 3px;
  border: 1px solid #8ea2a8; border-radius: 3px; background: #fff;
}
input[type=checkbox] { width: 18px; height: 18px; accent-color: var(--deep); margin: 0; vertical-align: middle; }
:disabled { opacity: .45; }
.changed:not([type=checkbox]) { border-color: var(--amber); background: var(--amber-bg); }
input[type=checkbox].changed { outline: 2px solid var(--amber); outline-offset: 2px; }
:focus-visible { outline: 3px solid var(--water); outline-offset: 2px; }
.scroll { overflow-x: auto; }
table { border-collapse: collapse; width: 100%; min-width: 660px; }
th { text-align: left; font-weight: 400; color: var(--soft); font-size: 13.5px; padding: 0 10px 6px 0; }
td { padding: 4px 10px 4px 0; }
td input:not([type=checkbox]), td select { margin: 0; }
td.n { width: 118px; } td.p { width: 128px; } td.u { width: 82px; color: var(--soft); font-size: 13.5px; padding-left: 0; }
.off td:first-child { color: var(--soft); }
.hint { color: var(--soft); font-size: 13.5px; margin: 10px 0 0; max-width: 72ch; }

button {
  font: inherit; padding: 8px 16px; border-radius: 3px; border: 1px solid var(--deep);
  background: #fff; color: var(--deep); cursor: pointer;
}
button:hover:enabled { background: #e8f1f3; }
button.go { background: var(--deep); color: #fff; }
button.go:hover:enabled { background: var(--water); }
button.risk { border-color: var(--red); color: var(--red); }
.row { display: flex; flex-wrap: wrap; gap: 10px; align-items: center; margin-top: 14px; }
pre { background: #eef3f4; padding: 12px; margin: 0; white-space: pre-wrap; word-break: break-all; font-size: 13px; }
ul { list-style: none; padding: 0; margin: 0; max-height: 190px; overflow: auto; }
li { padding: 3px 0; } li span { color: var(--soft); margin-right: 10px; } li.bad { color: var(--red); }

#bar {
  position: fixed; inset: auto 0 0 0; background: var(--ink); color: #fff; padding: 12px 24px;
  display: flex; flex-wrap: wrap; gap: 8px 14px; align-items: center;
}
#bar[hidden] { display: none; }
#bar .txt { flex: 1 1 260px; }
#bar button { border-color: #fff; background: transparent; color: #fff; }
#bar button:hover:enabled { background: #28454d; }
#bar button.go { background: #fff; color: var(--ink); }
#bar button.go:hover:enabled { background: var(--mist); }
#bar.bad { background: var(--red); }
@media (max-width: 900px) { main { grid-template-columns: minmax(0, 1fr); padding: 0 12px 120px; } #nodes { padding: 0 12px 14px; } #empty, #warn { margin: 0 12px 14px; } .tile { width: calc(50% - 5px); } header { padding: 14px 12px; } .gauge { max-width: 320px; margin: auto; } }
</style>
</head>
<body>
<header>
  <h1>Node HD430S dummy</h1>
  <span class="stat" id="sBroker">Broker: menghubungkan</span>
  <span class="stat" id="sEsp">ESP: menunggu</span>
</header>

<div id="nodes"><button type="button" id="add">Tambah node</button></div>
<p id="empty">Menunggu ESP. Nyalakan ESP dan tunggu sampai tersambung ke broker. Node akan muncul di sini sendiri, paling lama 15 detik.</p>
<p id="warn" hidden></p>

<main hidden>
  <div class="live">
    <svg class="gauge" viewBox="0 0 284 300" role="img" aria-label="Papan duga: tinggi air dan jarak sensor ke air">
      <rect x="0" y="8" width="284" height="10" fill="#10282f"/>
      <path d="M176 18h34l8 14h-50z" fill="#10282f"/>
      <g id="beam"><path id="beamP" d="M193 34v100" stroke="#b9281f" stroke-width="1.5" stroke-dasharray="4 4"/></g>
      <rect id="water" x="0" y="290" width="284" height="0" fill="#2a7f95" opacity=".32"/>
      <g id="surface"><path d="M0 0h284" stroke="#155263" stroke-width="2"/></g>
      <rect x="24" y="30" width="44" height="260" fill="#fff" stroke="#10282f"/>
      <g id="ticks"></g>
      <g id="emptyText"><text class="big" x="204" y="0" id="gEmpty"></text></g>
      <g id="lvlText"><text class="big" x="82" y="0" id="gLevel"></text></g>
      <rect x="0" y="290" width="284" height="8" fill="#52686f"/>
    </svg>
    <dl id="vals"></dl>
  </div>

  <form id="form" autocomplete="off">
    <section>
      <h2>Pengiriman</h2>
      <div class="grid">
        <label class="f">Nama node<input data-k="name" maxlength="24" required></label>
        <label class="f">Topic data<input data-k="topic" maxlength="64" required></label>
        <label class="f">Interval kirim (ms)<input data-k="interval" type="number" min="500" max="3600000"></label>
        <label class="f">Periode sinus (detik)<input data-k="period" type="number" min="2" max="86400"></label>
      </div>
      <div class="checks">
        <label class="c"><input type="checkbox" data-k="send">Kirim data</label>
        <label class="c"><input type="checkbox" data-k="retain">Retain</label>
        <label class="c"><input type="checkbox" data-k="mb_fail">Simulasi Modbus putus</label>
      </div>
      <div class="row"><button type="button" class="risk" data-cmd="del">Hapus node ini</button></div>
    </section>

    <section>
      <h2>Nilai dummy</h2>
      <div class="scroll"><table>
        <thead><tr><th>Data</th><th>Kirim</th><th>Pola</th><th>Nilai dasar</th><th colspan="2">Perubahan</th><th>Gagal baca</th></tr></thead>
        <tbody id="items"></tbody>
      </table></div>
      <p class="hint">Data yang tidak dicentang "Kirim" hilang dari JSON. "Gagal baca" mengirim null. Perubahan boleh negatif, misalnya jarak sensor yang turun saat air naik.</p>
    </section>

    <section>
      <h2>Relay simulasi</h2>
      <div class="grid">
        <label class="f">Mode<select data-k="relay.mode" data-n><option value="0">Manual</option><option value="1">Otomatis</option></select></label>
        <label class="f">Parameter<select data-k="relay.item" data-n id="rlItem"></select></label>
        <label class="f">Kondisi ON<select data-k="relay.cond" data-n><option value="0">nilai &gt; threshold</option><option value="1">nilai &lt; threshold</option></select></label>
        <label class="f">Threshold<input data-k="relay.th" type="number" step="any"></label>
        <label class="f">Hysteresis<input data-k="relay.hyst" type="number" step="any" min="0"></label>
        <label class="f">Jika data error<select data-k="relay.fail" data-n><option value="0">Relay OFF</option><option value="1">Relay ON</option><option value="2">Tahan kondisi terakhir</option></select></label>
      </div>
      <div class="row">
        <button type="button" data-cmd="on">Relay ON</button>
        <button type="button" data-cmd="off">Relay OFF</button>
        <span id="rlWhy"></span>
      </div>
      <p class="hint">Hanya mengubah status di JSON, tidak ada pin yang digerakkan. Tombol ON/OFF langsung terkirim dan memindahkan mode ke Manual.</p>
    </section>

    <section>
      <h2>JSON terakhir dari broker</h2>
      <pre id="raw">Belum ada data</pre>
      <p class="hint" id="rawInfo"></p>
    </section>

    <section>
      <h2>ESP tempat node ini berjalan</h2>
      <p id="dev" style="margin:0">Belum ada laporan dari ESP.</p>
      <div class="row">
        <button type="button" data-cmd="get">Baca ulang dari ESP</button>
        <button type="button" data-cmd="restart">Restart ESP</button>
        <button type="button" class="risk" data-cmd="reset">Hapus semua node di ESP ini</button>
      </div>
      <h2 style="margin-top:22px">Riwayat</h2>
      <ul id="events"></ul>
    </section>
  </form>
</main>

<dialog id="dlg">
  <form method="dialog" id="dForm" style="padding:0">
    <h2>Tambah node</h2>
    <label class="f">ESP<select id="dDev"></select></label>
    <label class="f">Nama node<input id="dName" maxlength="24" required></label>
    <label class="f">Topic data<input id="dTopic" maxlength="64" required></label>
    <label class="f">Salin nilai dari<select id="dFrom"></select></label>
    <p id="dErr" role="alert"></p>
    <div class="row">
      <button class="go" id="dOk">Tambah node</button>
      <button type="button" id="dCancel">Batal</button>
    </div>
  </form>
</dialog>

<div id="bar" role="status" hidden>
  <span class="txt" id="barTxt"></span>
  <button type="button" id="undo">Batalkan</button>
  <button type="button" class="go" id="save">Kirim ke ESP</button>
</div>

<script>
const $ = (id) => document.getElementById(id);
const ITEMS = [
  ['empty_height', 'Empty Height', 'm'], ['water_level', 'Water Level', 'm'],
  ['flow_velocity', 'Flow Velocity', 'm/s'], ['instant_flow', 'Instantaneous Flow', 'm³/s'],
  ['cumulative_flow', 'Cumulative Flow', 'm³'], ['flow_signal', 'Flow Signal', ''],
  ['level_signal', 'Water Level Signal', '']
];
let cfg = null;      // parameter node terpilih, dilaporkan ESP
let S = null;        // keadaan terakhir dari web_laptop.py
let sel = null;      // node terpilih, 'idEsp/slot'
let busy = false;
let note = null;     // {text, ok, until}

// ---------- bangun form ----------
$('items').innerHTML = ITEMS.map(([k, label, unit]) => `
  <tr data-item="${k}">
    <td>${label}${unit ? ' (' + unit + ')' : ''}</td>
    <td><input type="checkbox" data-k="items.${k}.on" aria-label="Kirim ${label}"></td>
    <td class="p"><select data-k="items.${k}.mode" data-n aria-label="Pola ${label}">
      <option value="0">Tetap</option><option value="1">Acak</option><option value="2">Sinus</option><option value="3">Naik terus</option></select></td>
    <td class="n"><input type="number" step="any" data-k="items.${k}.base" aria-label="Nilai dasar ${label}"></td>
    <td class="n"><input type="number" step="any" data-k="items.${k}.amp" aria-label="Perubahan ${label}"></td>
    <td class="u"></td>
    <td><input type="checkbox" data-k="items.${k}.err" aria-label="Gagal baca ${label}"></td>
  </tr>`).join('');
$('rlItem').innerHTML = ITEMS.map((x, i) => `<option value="${i}">${x[1]}</option>`).join('');
const fields = [...document.querySelectorAll('[data-k]')];

const allNodes = () => (S?.devs || []).flatMap((d) => d.nodes.map((n) => ({ ...n, d, id: d.id + '/' + n.slot })));
const current = () => allNodes().find((n) => n.id === sel);
// ESP melapor tiap 15 detik; lebih dari 40 detik berarti hilang
const online = (d) => d.age < 40;
const fresh = (n) => n.data.age !== null && n.data.age < Math.max(10, 3 * n.cfg.interval / 1000);

const at = (o, path) => path.split('.').reduce((a, k) => a?.[k], o);
function read(el) {
  if (el.type === 'checkbox') return el.checked;
  if (el.type === 'number' || 'n' in el.dataset) return el.value === '' ? null : Number(el.value);
  return el.value.trim();
}
const isChanged = (el) => cfg !== null && read(el) !== at(cfg, el.dataset.k);

function fill() {
  for (const el of fields) {
    const v = at(cfg, el.dataset.k);
    if (el.type === 'checkbox') el.checked = v; else el.value = v;
  }
  refresh();
}

function refresh() {
  let n = 0;
  for (const el of fields) {
    const c = isChanged(el);
    el.classList.toggle('changed', c);
    el.disabled = cfg === null || busy;
    n += c;
  }
  for (const tr of $('items').children) {
    const mode = tr.querySelector('select').value;
    tr.querySelector('.u').textContent = ['', '±', '± sinus', 'per menit'][mode] || '';
    if (mode === '0') tr.querySelector('[data-k$=".amp"]').disabled = true;
    tr.classList.toggle('off', !tr.querySelector('[data-k$=".on"]').checked);
  }
  document.querySelectorAll('[data-cmd]').forEach((b) => b.disabled = busy);
  $('add').disabled = busy || !S?.devs.length;

  if (note && Date.now() > note.until) note = null;
  const bar = $('bar');
  bar.hidden = !(n || busy || note);
  bar.classList.toggle('bad', !!note && !note.ok && !busy);
  $('barTxt').textContent = busy ? 'Menunggu balasan ESP...'
    : note ? note.text
    : n + ' perubahan belum dikirim';
  $('save').hidden = $('undo').hidden = !n;
  $('save').disabled = $('undo').disabled = busy;
  return n;
}

// ---------- kirim perintah ----------
async function send(body) {
  const c = current();
  if (c && !body.dev) body = { dev: c.d.id, node: c.slot, ...body };
  busy = true; note = null; refresh();
  let r;
  try {
    r = await (await fetch('/api/cmd', {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body)
    })).json();
  } catch (e) {
    r = { ok: false, msg: 'Program web_laptop.py di laptop tidak berjalan' };
  }
  busy = false;
  note = { text: r.msg, ok: r.ok, until: Date.now() + (r.ok ? 4000 : 12000) };
  await poll(r.ok && body.op !== 'relay');
  refresh();
  return r;
}

function save() {
  const p = {};
  for (const el of fields) {
    if (!isChanged(el)) continue;
    const v = read(el);
    if (v === null || !el.checkValidity()) {
      el.focus();
      note = { text: 'Isi nilai yang benar dulu: ' + (el.validationMessage || 'kolom masih kosong'), ok: false, until: Date.now() + 8000 };
      return refresh();
    }
    const path = el.dataset.k.split('.');
    let o = p;
    while (path.length > 1) { const k = path.shift(); o = o[k] ??= {}; }
    o[path[0]] = v;
  }
  if (Object.keys(p).length) send({ op: 'set', p });
}

$('form').addEventListener('input', () => { note = null; refresh(); });
$('form').addEventListener('submit', (e) => { e.preventDefault(); save(); });
$('save').onclick = save;
$('undo').onclick = () => { note = null; fill(); };
document.querySelectorAll('[data-cmd]').forEach((b) => b.onclick = () => {
  const c = b.dataset.cmd;
  if (c === 'on' || c === 'off') return send({ op: 'relay', on: c === 'on' });
  const n = current();
  if (c === 'del' && !confirm(`Hapus ${n.cfg.name}? ESP berhenti mengirim ke ${n.cfg.topic}.`)) return;
  if (c === 'reset' && !confirm(`Hapus semua node di ESP ${n.d.id} dan kembali ke satu node awal?`)) return;
  send({ op: c });
});

// ---------- pilih & tambah node ----------
function pick(id) {
  if (id === sel) return;
  if (cfg !== null && fields.some(isChanged) && !confirm('Perubahan yang belum dikirim akan hilang. Pindah node?')) return;
  sel = id; note = null; cfg = null; scaleMax = 0;
  sync(true);
}

function suggest() {
  const list = allNodes();
  const base = S.ctrl.split('/').slice(0, -1).join('/') || S.ctrl;
  let k = list.length + 1;
  while (list.some((n) => n.cfg.name === 'Node ' + k || n.cfg.topic === base + '/node' + k)) k++;
  $('dName').value = 'Node ' + k;
  $('dTopic').value = base + '/node' + k;
}

$('add').onclick = () => {
  const opt = (v, t) => { const o = document.createElement('option'); o.value = v; o.textContent = t; return o; };
  $('dDev').replaceChildren(...S.devs.map((d) => opt(d.id, `${d.id} (${d.nodes.length} dari ${d.dev.max} node${online(d) ? '' : ', offline'})`)));
  $('dFrom').replaceChildren(opt('', 'Nilai awal'), ...allNodes().map((n) => opt(n.id, n.cfg.name + ' (' + n.d.id + ')')));
  if (current()) $('dDev').value = current().d.id;
  $('dErr').textContent = '';
  suggest();
  $('dlg').showModal();
  $('dName').select();
};
$('dCancel').onclick = () => $('dlg').close();
$('dForm').addEventListener('submit', async (e) => {
  e.preventDefault();
  const src = allNodes().find((n) => n.id === $('dFrom').value);
  const dev = $('dDev').value;
  $('dOk').disabled = true; $('dErr').textContent = '';
  const r = await send({ op: 'add', dev, p: { ...(src?.cfg || {}), name: $('dName').value.trim(), topic: $('dTopic').value.trim() } });
  $('dOk').disabled = false;
  if (!r.ok) { note = null; refresh(); $('dErr').textContent = r.msg; return; }
  $('dlg').close();
  pick(dev + '/' + r.node);
});

const tiles = new Map();
function showTiles() {
  const list = allNodes();
  for (const [id, t] of tiles) if (!list.some((n) => n.id === id)) { t.remove(); tiles.delete(id); }
  for (const n of list) {
    let t = tiles.get(n.id);
    if (!t) {
      t = document.createElement('button');
      t.type = 'button'; t.className = 'tile';
      t.innerHTML = '<svg class="mini" viewBox="0 0 26 62" aria-hidden="true"><rect class="w" x="0" width="26" fill="#2a7f95" opacity=".45"/>' +
        '<path d="M7 1v60M7 1h9M7 13h6M7 25h9M7 37h6M7 49h9M7 61h6" stroke="#10282f" stroke-width="1.5" fill="none"/></svg><b></b><small></small><small></small>';
      t.onclick = () => pick(n.id);
      tiles.set(n.id, t);
      $('nodes').insertBefore(t, $('add'));
    }
    const d = parse(n.data.raw), lvl = d?.water_level, emp = d?.empty_height;
    const ok = typeof lvl === 'number';
    const share = ok ? Math.min(1, Math.max(0, lvl / Math.max(1, lvl + (typeof emp === 'number' ? emp : 0)))) : 0;
    const w = t.querySelector('.w');
    w.setAttribute('y', 62 - 62 * share); w.setAttribute('height', 62 * share);
    const [a, b] = t.querySelectorAll('small');
    t.querySelector('b').textContent = n.cfg.name;
    a.textContent = n.cfg.topic; t.title = n.cfg.topic + ' di ESP ' + n.d.id;
    const bad = !online(n.d) ? 'ESP offline' : !n.cfg.send ? '' : !fresh(n) ? 'tidak ada data' : '';
    b.textContent = bad || (!n.cfg.send ? 'kirim dimatikan' : ok ? 'Air ' + lvl.toFixed(3) + ' m' : 'air tidak ada');
    b.className = bad ? 'bad' : '';
    t.setAttribute('aria-pressed', n.id === sel);
  }
}

// ---------- tampilan langsung ----------
function parse(raw) {
  try { const d = JSON.parse(raw); return typeof d === 'object' ? d : null; } catch (e) { return null; }
}
function stat(id, text, ok) {
  $(id).textContent = text;
  $(id).className = 'stat ' + (ok ? 'ok' : 'bad');
}
const ago = (s) => s < 90 ? Math.round(s) + ' detik lalu' : Math.round(s / 60) + ' menit lalu';
const fmt = (v) => Math.abs(v) >= 1000 ? v.toFixed(1) : v.toFixed(3);

let scaleMax = 0;
function gauge(d) {
  const lvl = d?.water_level, emp = d?.empty_height;
  const okL = typeof lvl === 'number', okE = typeof emp === 'number';
  const max = Math.max(1, Math.ceil(((okL ? lvl : 0) + (okE ? emp : 0)) - 0.001));
  const top = 34, bot = 290, H = bot - top;
  if (max !== scaleMax && (okL || okE)) {
    scaleMax = max;
    const step = [0.1, 0.2, 0.5, 1, 2, 5, 10, 50, 100, 1000].find((s) => max / s <= 30) || max / 20;
    let h = '';
    for (let i = 0; i * step <= max + 1e-6; i++) {
      const y = bot - (i * step / max) * H, big = i % 5 === 0;
      h += `<path d="M24 ${y}h${big ? 22 : 12}" stroke="${big ? '#b9281f' : '#10282f'}" stroke-width="${big ? 2.5 : 1.2}"/>`;
      if (big && y > 44 && y < 286) h += `<text x="49" y="${y + 4}">${+(i * step).toFixed(1)}</text>`;
    }
    $('ticks').innerHTML = h;
  }
  const y = okL ? Math.min(bot, Math.max(top, bot - (lvl / max) * H)) : bot;
  $('water').setAttribute('y', y); $('water').setAttribute('height', bot - y);
  $('water').style.y = y + 'px'; $('water').style.height = (bot - y) + 'px';
  $('surface').style.transform = `translateY(${y}px)`;
  $('beamP').setAttribute('d', `M193 34V${okE ? y : 34}`);
  $('lvlText').style.transform = `translateY(${Math.min(282, y + 20)}px)`;
  $('emptyText').style.transform = `translateY(${(34 + y) / 2 + 5}px)`;
  $('gLevel').textContent = okL ? 'Air ' + lvl.toFixed(3) + ' m' : 'Tinggi air tidak ada';
  $('gEmpty').textContent = okE ? emp.toFixed(3) + ' m' : '';
}

function show(s) {
  stat('sBroker', 'Broker: ' + s.broker.msg, s.broker.ok);
  const on = s.devs.filter(online).length;
  stat('sEsp', `ESP online: ${on} dari ${s.devs.length}`, on > 0 && on === s.devs.length);
  showTiles();

  const seen = {};
  for (const n of allNodes()) (seen[n.cfg.topic] ??= []).push(`${n.cfg.name} (ESP ${n.d.id})`);
  const dup = Object.entries(seen).filter(([, v]) => v.length > 1);
  $('warn').hidden = !dup.length;
  $('warn').textContent = dup.map(([t, v]) => `Data ${v.join(' dan ')} tercampur karena sama-sama memakai topic ${t}. Ganti salah satu topic.`).join(' ');

  const n = current();
  $('empty').hidden = !!s.devs.length;
  document.querySelector('main').hidden = !n;
  if (!n) return;
  const d = parse(n.data.raw);
  gauge(d);
  const dl = $('vals');
  dl.textContent = '';
  const add = (k, v, err) => {
    const a = document.createElement('dt'), b = document.createElement('dd');
    a.textContent = k; b.textContent = v; if (err) b.className = 'err';
    dl.append(a, b);
  };
  if (d) {
    for (const [k, label, unit] of ITEMS) {
      if (k in d) add(label, typeof d[k] === 'number' ? fmt(d[k]) + ' ' + unit : 'null', d[k] === null);
    }
    add('Relay', (d.relay ? 'ON' : 'OFF') + ' (' + d.relay_mode + ')');
    add('Modbus', d.modbus_ok ? 'OK' : 'error', !d.modbus_ok);
    add('RSSI', d.rssi + ' dBm');
    add('Uptime', d.uptime + ' detik');
  }

  $('raw').textContent = n.data.raw ?? 'Belum ada data';
  $('rawInfo').textContent = `Topic ${n.data.topic}, ${n.data.count} pesan diterima laptop` + (n.data.age === null ? '.' : ', terakhir ' + ago(n.data.age) + '.');
  $('rlWhy').textContent = 'Sekarang ' + (n.run.relay ? 'ON' : 'OFF') + ', ' + n.run.why;
  const v = n.d.dev;
  $('dev').textContent = `ESP ${n.d.id}, IP ${v.ip}, WiFi ${v.ssid} (${v.rssi} dBm). Laporan ${ago(n.d.age)}: menyala ${v.up} detik, ` +
    `jam ${v.time}, node ini terkirim ${n.run.sent} dan gagal ${n.run.fail}, memori bebas ${Math.round(v.heap / 1024)} KB.`;
  const ul = $('events');
  ul.textContent = '';
  for (const e of s.events) {
    const li = document.createElement('li'), t = document.createElement('span');
    t.textContent = e.t; li.append(t, e.text); if (!e.ok) li.className = 'bad';
    ul.append(li);
  }
}

async function poll(force) {
  try {
    S = await (await fetch('/api/state')).json();
  } catch (e) {
    stat('sBroker', 'web_laptop.py tidak berjalan', false);
    return;
  }
  sync(force);
}

function sync(force) {
  if (!current()) {                  // belum memilih, atau node sudah dihapus
    sel = allNodes()[0]?.id ?? null;
    cfg = null; scaleMax = 0;
  }
  show(S);
  const next = current()?.cfg ?? null;
  const dirty = cfg !== null && fields.some(isChanged);
  if (next && JSON.stringify(next) !== JSON.stringify(cfg)) {
    cfg = next;
    if (!dirty || force) fill();     // jangan timpa isian yang belum dikirim
  } else if (next && force) fill();
  refresh();
}

refresh();
(async function loop() { await poll(); refresh(); setTimeout(loop, 1000); })();
</script>
</body>
</html>
"""

if __name__ == "__main__":
    main()