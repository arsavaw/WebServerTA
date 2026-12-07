/**
 * Backend IoT — satu tujuan untuk semua protokol:
 *   HTTP/2 (POST /ingest), WebSocket (/ws), CoAP (UDP 5683, POST /ingest),
 *   MQTT (berlangganan ke broker publik), XMPP-over-WebSocket (/xmpp, RFC 7395 versi minimal).
 *
 * Install  : npm install ws mqtt coap
 * Jalankan : node backend.js
 *
 * Environment variable (semua opsional):
 *   PORT=3000  HOST=127.0.0.1        HTTP/WebSocket (diakses lewat Nginx/Apache)
 *   COAP_PORT=5683                   UDP, mendengarkan di semua antarmuka (0 = nonaktif)
 *   MQTT_URL=mqtt://broker.hivemq.com:1883     (alternatif: mqtt://broker.emqx.io:1883)
 *   MQTT_PREFIX=iot-sim-unik         WAJIB sama dengan "Topic prefix" di MqttSimulator.
 *                                    Masuk: <prefix>/in/<device_id>   Teruskan keluar: <prefix>/out/<device_id>
 *   MQTT_QOS=1   FORWARD_TO_MQTT=1   (0 = jangan teruskan data HTTP/WS/CoAP/XMPP ke broker)
 *   ACK_AFTER_BROKER=1               balas ke klien setelah broker mengkonfirmasi (default: balas langsung)
 *   VERBOSE=1                        cetak setiap pesan yang diterima (lihat protokol + isi) di terminal backend
 *   XMPP_DOMAIN=localhost  XMPP_PASSWORD=...   (jika XMPP_PASSWORD diisi, autentikasi PLAIN diperiksa)
 *
 * Endpoint: POST /ingest, WS /ws, WS /xmpp, GET /dashboard (web), GET /data?limit=N, GET /series?limit=N, GET /stats, GET|POST /reset, GET /health
 */
const http = require("http");
const crypto = require("crypto");
const fs = require("fs");
const path = require("path");
const mqtt = require("mqtt");
const coap = require("coap");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3000;
// Di Railway/hosting, PORT disediakan platform -> dengarkan di semua antarmuka (0.0.0.0). Lokal (di belakang Nginx): 127.0.0.1.
const HOST = process.env.HOST || (process.env.PORT ? "0.0.0.0" : "127.0.0.1");
const COAP_PORT = Number(process.env.COAP_PORT ?? 5683);   // 0 = nonaktifkan CoAP (mis. di Railway yang tidak mendukung UDP publik)
const MQTT_URL = process.env.MQTT_URL || "mqtt://broker.hivemq.com:1883";
const PREFIX = process.env.MQTT_PREFIX || `iot-sim-${crypto.randomBytes(4).toString("hex")}`;
const QOS = Number(process.env.MQTT_QOS ?? 1);
const FORWARD = process.env.FORWARD_TO_MQTT !== "0";
const ACK_AFTER_BROKER = process.env.ACK_AFTER_BROKER === "1";
const XMPP_DOMAIN = process.env.XMPP_DOMAIN || "localhost";
const XMPP_PASSWORD = process.env.XMPP_PASSWORD || "";
const MAX_STORE = 1000;
const VERBOSE = process.env.VERBOSE === "1";   // 1 = cetak tiap pesan yang diterima di terminal

// ---------------------------------------------------------------- statistik
const store = [];
let stats;
const mq = { published: 0, failed: 0, totalAckMs: 0, received: 0 };
const SERIES_MAX = 2000;   // titik maksimum per device per parameter (terpisah dari 1000 pesan terakhir)
let series = {};            // parameter -> device -> [[t_terima, t_sensor, seq, nilai, protokol], ...]
function resetStats() {
  series = {};
  stats = { first: null, last: null, bytes: 0, byVia: {}, devices: {} };
  store.length = 0;
  mq.published = mq.failed = mq.totalAckMs = mq.received = 0;
}
resetStats();

function save(via, payload, bytes) {
  store.push({ received: new Date().toISOString(), via, ...payload });
  if (store.length > MAX_STORE) store.shift();
  const now = process.hrtime.bigint();
  if (stats.first === null) stats.first = now;
  stats.last = now;
  stats.bytes += bytes;
  stats.byVia[via] = (stats.byVia[via] || 0) + 1;
  const id = payload.device_id || "unknown";
  const d = (stats.devices[id] ??= { received: 0, maxSeq: 0, seqs: new Set(), duplicates: 0 });
  if (d.seqs.has(payload.seq)) d.duplicates++;
  else { d.seqs.add(payload.seq); d.received++; }
  if (payload.seq > d.maxSeq) d.maxSeq = payload.seq;
  addSeries(via, payload);
  if (VERBOSE) console.log(`[${via}] ${JSON.stringify(payload)}`);
}

// ---------------------------------------------------------------- parser data sensor -> deret per parameter
// Format 1: "SENSE 19:51:15.598 22-5-2020 T:27.64 H:75.75 P:91.87"      -> temperature, humidity, pressure
// Format 2: "SENSE 1 babe 2018-3-2 10:03:41.751 [256, -54, -54]"          -> vib_x, vib_y, vib_z (getaran tanah)
// Timestamp sensor tidak punya zona waktu -> diperlakukan sebagai UTC agar tampil persis seperti di data.
function toMs(dateStr, h, mi, s, frac) {
  let y, mo, d, m;
  if ((m = /^(\d{4})-(\d{1,2})-(\d{1,2})$/.exec(dateStr))) [y, mo, d] = [+m[1], +m[2], +m[3]];
  else if ((m = /^(\d{1,2})-(\d{1,2})-(\d{4})$/.exec(dateStr))) [d, mo, y] = [+m[1], +m[2], +m[3]];
  else return null;
  return Date.UTC(y, mo - 1, d, +h, +mi, +s, frac ? Math.round(parseFloat("0." + frac) * 1000) : 0);
}

function parseSense(line) {
  line = line.trim();
  let m = /^SENSE\s+(\d{1,2}):(\d{2}):(\d{2})(?:\.(\d+))?\s+(\S+)\s+(.+)$/.exec(line);
  if (m) {
    const names = { T: "temperature", H: "humidity", P: "pressure" };
    const fields = {};
    for (const kv of m[6].matchAll(/([A-Za-z_]\w*):(-?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?)/g))
      fields[names[kv[1].toUpperCase()] || kv[1].toLowerCase()] = parseFloat(kv[2]);
    return Object.keys(fields).length ? { ts: toMs(m[5], m[1], m[2], m[3], m[4]), fields } : null;
  }
  m = /^SENSE\s+(\S+)\s+(\S+)\s+(\S+)\s+(\d{1,2}):(\d{2}):(\d{2})(?:\.(\d+))?\s*\[([^\]]*)\]/.exec(line);
  if (m) {
    const vals = m[8].split(",").map((x) => parseFloat(x)).filter(Number.isFinite);
    if (!vals.length) return null;
    const axes = ["vib_x", "vib_y", "vib_z"], fields = {};
    vals.forEach((v, i) => { fields[axes[i] || "vib_" + (i + 1)] = v; });
    return { ts: toMs(m[3], m[4], m[5], m[6], m[7]), fields };
  }
  return null;
}

function flat(v, key, out) {   // data terstruktur (mis. dari CSV): semua nilai numerik
  if (typeof v === "number" && Number.isFinite(v)) { if (key && key !== "pad") out[key] = v; }
  else if (Array.isArray(v)) v.forEach((x, i) => flat(x, key + "[" + (i + 1) + "]", out));
  else if (v && typeof v === "object") for (const k of Object.keys(v)) flat(v[k], key ? key + "." + k : k, out);
  return out;
}

function addSeries(via, payload) {
  const line = payload.data && typeof payload.data.line === "string" ? payload.data.line : null;
  const parsed = line ? parseSense(line) : null;
  const f = parsed ? parsed.fields : flat(payload.data, "", {});
  const dev = payload.device_id || "unknown", t = Date.now();
  for (const k of Object.keys(f)) {
    const arr = ((series[k] ??= {})[dev] ??= []);
    arr.push([t, parsed ? parsed.ts : null, payload.seq, f[k], via]);
    if (arr.length > SERIES_MAX + 200) arr.splice(0, 200);
  }
}

function buildStats() {
  const devs = Object.entries(stats.devices).map(([device, d]) => ({
    device, received: d.received, maxSeq: d.maxSeq, missing: d.maxSeq - d.received, duplicates: d.duplicates,
  }));
  const received = devs.reduce((a, d) => a + d.received, 0);
  const expected = devs.reduce((a, d) => a + d.maxSeq, 0);
  const missing = expected - received;
  const durSec = stats.first === null ? 0 : Number(stats.last - stats.first) / 1e9;
  return {
    received, expected, missing,
    lossPercent: expected ? +(missing / expected * 100).toFixed(3) : 0,
    note: "loss dihitung dari celah seq; pesan hilang di ujung urutan tidak terdeteksi",
    bytes: stats.bytes,
    avgMessageBytes: received ? +(stats.bytes / received).toFixed(1) : 0,
    durationSec: +durSec.toFixed(3),
    messageRate: durSec ? +(received / durSec).toFixed(2) : 0,
    throughputBps: durSec ? +(stats.bytes / durSec).toFixed(1) : 0,
    byProtocol: stats.byVia,
    mqtt: {
      broker: MQTT_URL, topicPrefix: PREFIX, qos: QOS, connected: client.connected, forward: FORWARD,
      subscribedReceived: mq.received, published: mq.published, failed: mq.failed,
      avgBrokerAckMs: mq.published ? +(mq.totalAckMs / mq.published).toFixed(2) : 0,
      ackAfterBroker: ACK_AFTER_BROKER,
    },
    devices: devs,
  };
}

// ---------------------------------------------------------------- MQTT (broker publik)
const client = mqtt.connect(MQTT_URL, {
  clientId: `iot-backend-${crypto.randomBytes(4).toString("hex")}`,
  reconnectPeriod: 3000,
  connectTimeout: 10000,
});
client.on("connect", () => {
  console.log(`[MQTT] terhubung ke ${MQTT_URL}`);
  client.subscribe(`${PREFIX}/in/#`, { qos: QOS }, (err) =>
    console.log(err ? `[MQTT] gagal subscribe: ${err.message}` : `[MQTT] berlangganan ${PREFIX}/in/#`));
});
client.on("reconnect", () => console.log("[MQTT] mencoba menyambung ulang..."));
client.on("offline", () => console.log("[MQTT] offline"));
client.on("error", (e) => console.log("[MQTT] error:", e.message));

// Pesan dari MqttSimulator (lewat broker) -> dicatat sebagai protokol "MQTT"
client.on("message", (topic, buf) => {
  const text = buf.toString("utf8");
  const payload = parse(text);
  if (!payload) return;
  mq.received++;
  ingest("MQTT", payload, text, buf.length, false).catch(() => {});
});

function publish(payload, text) {
  const topic = `${PREFIX}/out/${payload.device_id || "unknown"}`;
  const t0 = process.hrtime.bigint();
  return new Promise((resolve, reject) => {
    client.publish(topic, text, { qos: QOS }, (err) => {
      if (err) { mq.failed++; return reject(err); }
      mq.published++;
      mq.totalAckMs += Number(process.hrtime.bigint() - t0) / 1e6;
      resolve();
    });
  });
}

// ---------------------------------------------------------------- pemrosesan pesan
function parse(text) { try { return JSON.parse(text); } catch { return null; } }

/** Simpan, lalu (opsional) teruskan ke broker. forward=false untuk pesan yang sudah datang dari broker. */
async function ingest(via, payload, text, bytes, forward = true) {
  save(via, payload, bytes);
  if (!forward || !FORWARD) return;
  const p = publish(payload, text);
  if (ACK_AFTER_BROKER) await p;
  else p.catch((e) => console.log("[MQTT] gagal publish:", e.message));
}

function sendJson(res, code, obj) {
  res.writeHead(code, { "content-type": "application/json" });
  res.end(JSON.stringify(obj));
}

// ---------------------------------------------------------------- HTTP
const server = http.createServer((req, res) => {
  const url = req.url.split("?")[0];
  if (req.method === "POST" && url === "/ingest") {
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", () => {
      const body = Buffer.concat(chunks);
      const text = body.toString("utf8");
      const payload = parse(text);
      if (!payload) return sendJson(res, 400, { status: "error", message: "JSON tidak valid" });
      const via = req.headers["x-client-protocol"] || `HTTP/${req.httpVersion}`;   // diisi Nginx/Apache
      ingest(via, payload, text, body.length)
        .then(() => sendJson(res, 200, { status: "ok" }))
        .catch((e) => sendJson(res, 502, { status: "error", message: "broker: " + e.message }));
    });
  } else if (req.method === "GET" && (url === "/dashboard" || url === "/")) {
    // Dashboard web (dashboard.html di folder yang sama dengan backend.js)
    fs.readFile(path.join(__dirname, "dashboard.html"), (err, buf) => {
      if (err) return sendJson(res, 404, { status: "dashboard.html tidak ditemukan di folder backend" });
      res.writeHead(200, {
        "content-type": "text/html; charset=utf-8",
        "content-security-policy": "default-src 'none'; connect-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'",
      });
      res.end(buf);
    });
  } else if (req.method === "GET" && url === "/series") {
    const limit = Math.min(Math.max(parseInt(new URL(req.url, "http://x").searchParams.get("limit"), 10) || 500, 1), SERIES_MAX);
    const out = {};
    for (const [f, dm] of Object.entries(series)) {
      out[f] = {};
      for (const [d, arr] of Object.entries(dm)) out[f][d] = arr.slice(-limit);
    }
    sendJson(res, 200, { fields: out });
  } else if (req.method === "GET" && url === "/data") {
    const limit = Math.min(Math.max(parseInt(new URL(req.url, "http://x").searchParams.get("limit"), 10) || 20, 1), MAX_STORE);
    sendJson(res, 200, store.slice(-limit));   // urutan: terlama -> terbaru
  }
  else if (req.method === "GET" && url === "/stats") sendJson(res, 200, buildStats());
  else if (req.method === "GET" && url === "/health") sendJson(res, 200, { status: "ok", mqttConnected: client.connected });
  else if (url === "/reset" && (req.method === "POST" || req.method === "GET")) {
    resetStats();
    console.log("[stats] direset");
    sendJson(res, 200, { status: "reset" });
  } else sendJson(res, 404, { status: "not found" });
});

// ---------------------------------------------------------------- WebSocket (/ws)
const wss = new WebSocketServer({ noServer: true });
wss.on("connection", (ws) => {
  console.log("[WebSocket] klien terhubung");
  ws.on("message", async (msg) => {
    const text = msg.toString();
    const payload = parse(text);
    if (!payload) return ws.send("error: JSON tidak valid");
    try {
      await ingest("WebSocket", payload, text, Buffer.byteLength(text));
      ws.send(`ok seq=${payload.seq}`);
    } catch (e) { ws.send(`error seq=${payload.seq}`); }
  });
  ws.on("close", () => console.log("[WebSocket] klien terputus"));
});

// ---------------------------------------------------------------- XMPP over WebSocket (/xmpp, RFC 7395, subset minimal)
// Mendukung: <open>, SASL PLAIN, resource binding, <message> + receipt (XEP-0184). Bukan server XMPP penuh.
const NS_FRAME = "urn:ietf:params:xml:ns:xmpp-framing";
const NS_STREAM = "http://etherx.jabber.org/streams";
const xmlUnesc = (s) => s.replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&quot;/g, '"').replace(/&apos;/g, "'").replace(/&amp;/g, "&");
const xmlEsc = (s) => s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
const attr = (tag, name) => { const m = new RegExp(`\\b${name}=(["'])(.*?)\\1`).exec(tag); return m ? m[2] : ""; };

const xwss = new WebSocketServer({
  noServer: true,
  handleProtocols: (protocols) => (protocols.has("xmpp") ? "xmpp" : false),
});
xwss.on("connection", (ws) => {
  console.log("[XMPP] klien terhubung");
  const st = { authed: false, jid: "" };
  ws.on("message", async (msg) => {
    const x = msg.toString().trim();
    if (x.startsWith("<open")) {
      ws.send(`<open xmlns="${NS_FRAME}" from="${XMPP_DOMAIN}" id="s${Date.now()}" version="1.0" xml:lang="en"/>`);
      ws.send(st.authed
        ? `<stream:features xmlns:stream="${NS_STREAM}"><bind xmlns="urn:ietf:params:xml:ns:xmpp-bind"/></stream:features>`
        : `<stream:features xmlns:stream="${NS_STREAM}"><mechanisms xmlns="urn:ietf:params:xml:ns:xmpp-sasl"><mechanism>PLAIN</mechanism></mechanisms></stream:features>`);
    } else if (x.startsWith("<auth")) {
      const b64 = (/>([^<]*)</.exec(x) || [, ""])[1];
      const [, user = "", pass = ""] = Buffer.from(b64, "base64").toString("utf8").split("\0");
      if (XMPP_PASSWORD && pass !== XMPP_PASSWORD) {
        ws.send(`<failure xmlns="urn:ietf:params:xml:ns:xmpp-sasl"><not-authorized/></failure>`);
        return;
      }
      st.authed = true; st.user = user || "anon";
      ws.send(`<success xmlns="urn:ietf:params:xml:ns:xmpp-sasl"/>`);
    } else if (x.startsWith("<iq")) {
      const id = attr(x.match(/^<iq\b[^>]*>/)[0], "id");
      const res = (/<resource>(.*?)<\/resource>/.exec(x) || [, "res"])[1];
      st.jid = `${st.user}@${XMPP_DOMAIN}/${res}`;
      ws.send(`<iq xmlns="jabber:client" type="result" id="${id}"><bind xmlns="urn:ietf:params:xml:ns:xmpp-bind"><jid>${xmlEsc(st.jid)}</jid></bind></iq>`);
    } else if (x.startsWith("<message")) {
      const tag = x.match(/^<message\b[^>]*>/)[0];
      const id = attr(tag, "id");
      const body = /<body>([\s\S]*?)<\/body>/.exec(x);
      const text = body ? xmlUnesc(body[1]) : "";
      const payload = parse(text);
      if (!payload || !st.authed) return;
      try {
        await ingest("XMPP", payload, text, Buffer.byteLength(x));   // ukuran = seluruh stanza XML
        if (id) ws.send(`<message xmlns="jabber:client" from="${attr(tag, "to") || "iot@" + XMPP_DOMAIN}" to="${xmlEsc(st.jid)}" id="r-${id}"><received xmlns="urn:xmpp:receipts" id="${id}"/></message>`);
      } catch (e) { /* tanpa receipt -> dianggap loss oleh klien */ }
    } else if (x.startsWith("<close")) {
      ws.send(`<close xmlns="${NS_FRAME}"/>`);
      ws.close();
    }
  });
  ws.on("close", () => console.log("[XMPP] klien terputus"));
});

server.on("upgrade", (req, socket, head) => {
  const path = req.url.split("?")[0];
  const target = path === "/ws" ? wss : path === "/xmpp" ? xwss : null;
  if (!target) return socket.destroy();
  target.handleUpgrade(req, socket, head, (ws) => target.emit("connection", ws, req));
});

// ---------------------------------------------------------------- CoAP (UDP)
const coapServer = coap.createServer({ type: "udp4" });
coapServer.on("request", async (req, res) => {
  const path = req.url.split("?")[0];
  if (req.method !== "POST" || path !== "/ingest") { res.code = "4.04"; return res.end(); }
  const text = req.payload.toString("utf8");
  const payload = parse(text);
  if (!payload) { res.code = "4.00"; return res.end("invalid json"); }
  try {
    await ingest("CoAP", payload, text, req.payload.length);
    res.code = "2.04";
    res.end(`ok seq=${payload.seq}`);
  } catch (e) { res.code = "5.02"; res.end(); }
});
coapServer.on("error", (e) => console.log("[CoAP] error:", e.message));

server.listen(PORT, HOST, () => {
  console.log(`Backend HTTP/WS/XMPP : http://${HOST}:${PORT}  (akses publik lewat Nginx/Apache)`);
  console.log(`MQTT broker publik   : ${MQTT_URL}`);
  console.log(`Topik                : ${PREFIX}/in/<device>  (masuk)   ${PREFIX}/out/<device>  (diteruskan: ${FORWARD ? "ya" : "tidak"})`);
});
if (COAP_PORT > 0) coapServer.listen(COAP_PORT, () => console.log(`CoAP (UDP)           : coap://0.0.0.0:${COAP_PORT}/ingest`));
else console.log("CoAP (UDP)           : nonaktif (COAP_PORT=0)");

process.on("SIGINT", () => { client.end(true, () => process.exit(0)); });