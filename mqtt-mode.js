// ===== MQTT mode (send/receive Meshtastic packets over MQTT, in the browser) =====
// Based on Christian's MQTT mode code, with the missing helper functions added
// so it runs on its own page. Browsers can only do MQTT over secure WebSockets
// (wss://), so the bridge must support that.
//
// Changes from the original:
//  - Added the helpers it needed: $, log, tag, varint, fixed32, lenField, decode, get
//  - Password and PSK are NOT hardcoded (your repo is public). Type them on the page.
//  - Skips packets from other channels before decrypting (no garbage messages)
//  - Logs every connection step so you can see where it stops
//  - Confirms your own sends when the broker echoes them back
//  - Adds a form to send the class JSON reading

const MQTT_DEFAULTS = {
  url: "wss://jolly-star-7fed.chrisivongxay.workers.dev/mqtt",
  user: "meshdev",
  root: "msh/US",
  channel: "SENG3240",
  // pass and key are entered on the page, not stored here
};

/* ---------- Helpers the original code expected to exist ---------- */
const $ = (id) => document.getElementById(id);
const TEXT_APP = 1;
const BROADCAST = 0xffffffff;
const MAX_PAYLOAD_BYTES = 237;
const nodeNames = {};

function log(type, msg) {
  const icon = { tx: "📤", rx: "📥", sys: "ℹ️", err: "❌", ok: "✅" }[type] || "";
  $("log").textContent = `[${new Date().toLocaleTimeString()}] ${icon} ${msg}\n` + $("log").textContent;
}

// Protobuf writing helpers (return plain arrays of bytes)
function varint(n) {
  const out = [];
  n = Number(n);
  while (n > 127) { out.push((n % 128) | 0x80); n = Math.floor(n / 128); }
  out.push(n);
  return out;
}
const tag = (field, wireType) => varint(field * 8 + wireType);
function fixed32(v) {
  v = v >>> 0;
  return [v & 255, (v >>> 8) & 255, (v >>> 16) & 255, (v >>> 24) & 255];
}
const lenField = (field, bytes) => [...tag(field, 2), ...varint(bytes.length), ...bytes];

// Protobuf reader: returns { fieldNumber: [values...] }
function decode(buf) {
  const out = {};
  let i = 0;
  const rv = () => {
    let r = 0, m = 1, b;
    do { b = buf[i++]; r += (b & 0x7f) * m; m *= 128; } while (b & 0x80);
    return r;
  };
  while (i < buf.length) {
    const key = rv(), f = Math.floor(key / 8), wt = key & 7;
    let v;
    if (wt === 0) v = rv();
    else if (wt === 1) { v = buf.slice(i, i + 8); i += 8; }
    else if (wt === 2) { const len = rv(); v = buf.slice(i, i + len); i += len; }
    else if (wt === 5) { v = (buf[i] | (buf[i + 1] << 8) | (buf[i + 2] << 16) | (buf[i + 3] << 24)) >>> 0; i += 4; }
    else throw new Error("Unsupported wire type " + wt);
    if (i > buf.length) throw new Error("Truncated protobuf");
    (out[f] ||= []).push(v);
  }
  return out;
}
const get = (msg, field) => (msg && msg[field] ? msg[field][0] : undefined);

/* ---------- Original MQTT mode code (lightly fixed) ---------- */
const DEFAULT_PSK = [0xd4,0xf1,0xbb,0x3a,0x20,0x29,0x07,0x59,0xf0,0xbc,0xff,0xab,0xcf,0x4e,0x69,0x01];
let mqttClient = null, mqttKey = null, mqttCfg = null, everConnected = false;
const sentIds = new Set();

const MY_NODE = (() => { // random node number for this browser
  let n;
  try { n = Number(localStorage.getItem("myNode")); } catch {}
  if (!n) {
    n = (Math.floor(Math.random() * 0xfffffff0) + 1) >>> 0;
    try { localStorage.setItem("myNode", n); } catch {}
  }
  return n >>> 0;
})();
const myId = () => "!" + MY_NODE.toString(16).padStart(8, "0");

function expandKey(b64) {
  const raw = Uint8Array.from(atob(b64.trim()), (c) => c.charCodeAt(0));
  if (raw.length === 1) {
    if (raw[0] === 0) return null; // no encryption
    const k = Uint8Array.from(DEFAULT_PSK);
    k[15] = (k[15] + raw[0] - 1) & 255;
    return k;
  }
  if (raw.length !== 16 && raw.length !== 32) throw new Error("Key must be 1, 16 or 32 bytes");
  return raw;
}

function channelHash(name, key) {
  let h = 0;
  for (const b of new TextEncoder().encode(name)) h ^= b;
  for (const b of key || []) h ^= b;
  return h & 0xff;
}

// AES-CTR, same as the radio firmware. Encrypt and decrypt are the same operation.
async function meshCrypt(key, packetId, fromNode, data) {
  if (!key) return data;
  const nonce = new Uint8Array(16);
  const dv = new DataView(nonce.buffer);
  dv.setUint32(0, packetId >>> 0, true); // packet id as 64-bit little endian
  dv.setUint32(8, fromNode >>> 0, true); // sender node number
  const k = await crypto.subtle.importKey("raw", key, "AES-CTR", false, ["encrypt"]);
  return new Uint8Array(await crypto.subtle.encrypt({ name: "AES-CTR", counter: nonce, length: 64 }, k, data));
}

async function buildEnvelope(text) {
  const id = (Math.floor(Math.random() * 0xfffffffe) + 1) >>> 0;
  const data = new Uint8Array([...tag(1, 0), ...varint(TEXT_APP),
    ...lenField(2, new TextEncoder().encode(text))]);
  const enc = await meshCrypt(mqttKey, id, MY_NODE, data);
  const packet = [
    ...tag(1, 5), ...fixed32(MY_NODE),                                // from
    ...tag(2, 5), ...fixed32(BROADCAST),                              // to
    ...tag(3, 0), ...varint(channelHash(mqttCfg.channel, mqttKey)),   // channel hash
    ...lenField(5, enc),                                              // encrypted
    ...tag(6, 5), ...fixed32(id),                                     // id
    ...tag(9, 0), ...varint(3),                                       // hop_limit
    ...tag(15, 0), ...varint(3),                                      // hop_start
  ];
  const envelope = new Uint8Array([
    ...lenField(1, packet),                                           // ServiceEnvelope.packet
    ...lenField(2, new TextEncoder().encode(mqttCfg.channel)),        // channel_id
    ...lenField(3, new TextEncoder().encode(myId())),                 // gateway_id
  ]);
  return { id, envelope };
}

async function handleMqttMessage(topic, payload) {
  try {
    const env = decode(new Uint8Array(payload));
    const p = decode(get(env, 1) || new Uint8Array());
    const from = get(p, 1) >>> 0;
    const id = get(p, 6) >>> 0;
    if (!from) return;

    // Our own message coming back means the broker received it
    if (from === MY_NODE) {
      if (sentIds.delete(id)) log("ok", `Broker echoed back packet ${id.toString(16)}: it was published`);
      return;
    }

    let dataBytes = get(p, 4); // already decoded
    if (!dataBytes && get(p, 5)) {
      if ((get(p, 3) ?? 0) !== channelHash(mqttCfg.channel, mqttKey)) return; // other channel/key
      dataBytes = await meshCrypt(mqttKey, id, from, get(p, 5));
    }
    if (!dataBytes) return;
    const d = decode(dataBytes);
    if (get(d, 1) !== TEXT_APP) return;
    const text = new TextDecoder().decode(get(d, 2) || new Uint8Array());
    const name = nodeNames[from] || "!" + from.toString(16).padStart(8, "0");
    log("rx", `[MQTT] ${name}: ${text}`);
  } catch { /* not decodable with our key: ignore */ }
}

function mqttConnect() {
  if (typeof mqtt === "undefined") return log("err", "MQTT library didn't load (check internet)");
  if (mqttClient) mqttClient.end(true);
  mqttCfg = {
    url: $("mqttUrl").value.trim(), user: $("mqttUser").value.trim(), pass: $("mqttPass").value,
    root: $("mqttRoot").value.trim().replace(/\/+$/, ""), channel: $("mqttChannel").value.trim(),
    key: $("mqttKey").value.trim(),
  };
  if (!mqttCfg.url.startsWith("wss://")) return log("err", "Bridge URL must start with wss://");
  if (!mqttCfg.key) return log("err", "Paste the channel PSK first");
  try { mqttKey = expandKey(mqttCfg.key); } catch (e) { return log("err", "Bad key: " + e.message); }

  everConnected = false;
  setMqttStatus("connecting");
  log("sys", `Connecting to ${mqttCfg.url} as ${myId()}...`);

  mqttClient = mqtt.connect(mqttCfg.url, {
    username: mqttCfg.user || undefined, password: mqttCfg.pass || undefined,
    clientId: "web-" + myId().slice(1) + "-" + Math.random().toString(16).slice(2, 6),
    reconnectPeriod: 5000, connectTimeout: 10000,
  });

  mqttClient.on("connect", () => {
    everConnected = true;
    const sub = `${mqttCfg.root}/2/e/${mqttCfg.channel}/#`;
    mqttClient.subscribe(sub, (err) => {
      if (err) log("err", "Subscribe failed: " + err.message);
      else log("ok", `Subscribed to ${sub}`);
    });
    setMqttStatus("connected");
    log("ok", `MQTT connected as ${myId()}`);
  });
  mqttClient.on("message", handleMqttMessage);
  mqttClient.on("error", (e) => log("err", "MQTT error: " + e.message));
  mqttClient.on("close", () => {
    if (!everConnected) log("err", "Connection closed before the broker said 'connected'");
  });
  mqttClient.on("offline", () => setMqttStatus("disconnected"));
  mqttClient.on("reconnect", () => { setMqttStatus("connecting"); log("sys", "Retrying..."); });
}

function mqttDisconnect() {
  mqttClient?.end(true);
  mqttClient = null;
  setMqttStatus("disconnected");
  log("sys", "MQTT disconnected");
}

async function mqttSend(text) {
  if (!mqttClient?.connected) return log("err", "MQTT not connected");
  if (new TextEncoder().encode(text).length > MAX_PAYLOAD_BYTES) return log("err", "Message is over 237 bytes");
  const topic = `${mqttCfg.root}/2/e/${mqttCfg.channel}/${myId()}`;
  const { id, envelope } = await buildEnvelope(text);
  sentIds.add(id);
  mqttClient.publish(topic, envelope, (err) => {
    if (err) log("err", "MQTT send failed: " + err.message);
  });
  log("tx", `[MQTT] me → ${mqttCfg.channel}: ${text}`);
}

function setMqttStatus(s) {
  $("mqttStatus").textContent = s;
  $("mqttStatus").className = "badge " + s;
  $("mqttConnectBtn").disabled = s !== "disconnected";
  $("mqttDisconnectBtn").disabled = s === "disconnected";
  updateSendButtons();
}

function updateSendButtons() {
  const ok = !!mqttClient?.connected;
  $("sendBtn").disabled = !ok;
  $("plainBtn").disabled = !ok;
}

/* ---------- Class JSON reading ---------- */
function parseValue(variable, raw) {
  if (variable === "verification_key") return raw; // keep leading zeros
  if (raw === "true") return true;
  if (raw === "false") return false;
  if (raw !== "" && !isNaN(raw)) return Number(raw);
  return raw;
}

function buildReading() {
  const variable = $("variable").value;
  return JSON.stringify({
    node_id: $("nodeName").value.trim().toLowerCase(),
    timestamp: new Date().toISOString().replace(/\.\d{3}Z$/, "Z"),
    data_packs: [{ variable, value: parseValue(variable, $("value").value.trim()) }],
  });
}

function updatePreview() {
  const msg = buildReading();
  const n = new TextEncoder().encode(msg).length;
  $("preview").textContent = msg;
  $("byteCount").textContent = n;
}

window.addEventListener("load", () => {
  for (const [k, v] of Object.entries(MQTT_DEFAULTS)) $("mqtt" + k[0].toUpperCase() + k.slice(1)).value = v;
  $("mqttNodeId").textContent = myId();
  $("mqttConnectBtn").onclick = mqttConnect;
  $("mqttDisconnectBtn").onclick = mqttDisconnect;
  $("sendBtn").onclick = async () => {
    if (!$("nodeName").value.trim()) return log("err", "Enter your node name");
    if (!$("value").value.trim()) return log("err", "Enter a value");
    await mqttSend(buildReading());
    updatePreview();
  };
  $("plainBtn").onclick = () => {
    const t = $("plainText").value.trim();
    if (t) mqttSend(t);
  };
  ["nodeName", "variable", "value"].forEach((id) => {
    $(id).addEventListener("input", updatePreview);
    $(id).addEventListener("change", updatePreview);
  });
  setMqttStatus("disconnected");
  updatePreview();
});
