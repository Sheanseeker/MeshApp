/* ============================================================
   Mesh BLE Messenger
   - Bluetooth: browser -> T1000-E -> LoRa -> SENG3240
   - MQTT (optional checkbox): browser -> wss:// bridge -> broker
   When both are on, one Send goes out both ways with the SAME
   packet id, so receivers can de-duplicate it.
   The dashboard (dashboard.js) runs separately and only reads the class API.
   ============================================================ */
'use strict';

/* ---------------- Constants ---------------- */
const UUID = {
  service:   '6ba1b218-15a8-461f-9fa8-5dcae273eafd',
  toRadio:   'f75c76d2-129e-4dad-a1dd-7866124401e7', // write
  fromRadio: '2c55e69e-4993-11ed-b878-0242ac120002', // read
  fromNum:   'ed9da18c-a800-4f66-a670-aa7547e34453', // notify
};
const MAX_PAYLOAD_BYTES = 237;
const BROADCAST = 0xffffffff;
const PORT = { TEXT: 1, ROUTING: 5, ADMIN: 6 };
const ACK_TIMEOUT_MS = 60000;
const ROUTING_ERRORS = {
  1: 'NO_ROUTE', 2: 'GOT_NAK', 3: 'TIMEOUT', 4: 'NO_INTERFACE (radio not transmitting)',
  5: 'MAX_RETRANSMIT', 6: 'NO_CHANNEL (channel slot not found on radio)', 7: 'TOO_LARGE',
  8: 'NO_RESPONSE', 9: 'DUTY_CYCLE_LIMIT', 32: 'BAD_REQUEST', 33: 'NOT_AUTHORIZED',
};
// Meshtastic default key (PSK "AQ==" expands to this)
const DEFAULT_KEY = [0xd4, 0xf1, 0xbb, 0x3a, 0x20, 0x29, 0x07, 0x59,
                     0xf0, 0xbc, 0xff, 0xab, 0xcf, 0x4e, 0x69, 0x01];

/* ---------------- State ---------------- */
const state = {
  device: null, toRadio: null, fromRadio: null, fromNum: null,
  ready: false, configId: 0, myNodeNum: null,
  channels: new Map(), nodes: new Map(), activeChannel: null,
  pending: new Map(), pollTimer: null, draining: false,
  mqtt: { client: null, connected: false, cryptoKey: null, channelName: '',
          channelHash: 0, nodeNum: 0, topicBase: '' },
  messages: [], seenIds: new Set(), myIds: new Set(),
};

/* ============================================================
   PROTOBUF WRITER / READER
   ============================================================ */
class PbWriter {
  constructor() { this.b = []; }
  varint(n) {
    n = Number(n);
    while (n > 127) { this.b.push((n % 128) | 0x80); n = Math.floor(n / 128); }
    this.b.push(n);
    return this;
  }
  tag(f, wt)    { return this.varint(f * 8 + wt); }
  uint(f, v)    { return this.tag(f, 0).varint(v); }
  bool(f, v)    { return v ? this.uint(f, 1) : this; }
  fixed32(f, v) {
    this.tag(f, 5); v = v >>> 0;
    this.b.push(v & 255, (v >>> 8) & 255, (v >>> 16) & 255, (v >>> 24) & 255);
    return this;
  }
  bytes(f, arr) { this.tag(f, 2).varint(arr.length); for (const x of arr) this.b.push(x); return this; }
  string(f, s)  { return this.bytes(f, new TextEncoder().encode(s)); }
  msg(f, w)     { return this.bytes(f, w.b); }
  done()        { return new Uint8Array(this.b); }
}

function pbDecode(buf) {
  const out = {};
  let i = 0;
  const rv = () => { let r = 0, m = 1, b; do { b = buf[i++]; r += (b & 0x7f) * m; m *= 128; } while (b & 0x80); return r; };
  while (i < buf.length) {
    const key = rv(), f = Math.floor(key / 8), wt = key & 7;
    let v;
    if (wt === 0) v = rv();
    else if (wt === 1) { v = buf.slice(i, i + 8); i += 8; }
    else if (wt === 2) { const len = rv(); v = buf.slice(i, i + len); i += len; }
    else if (wt === 5) { v = (buf[i] | (buf[i + 1] << 8) | (buf[i + 2] << 16) | (buf[i + 3] << 24)) >>> 0; i += 4; }
    else throw new Error(`Unsupported wire type ${wt}`);
    if (i > buf.length) throw new Error('Truncated protobuf');
    (out[f] ||= []).push(v);
  }
  return out;
}
const first = (m, f) => (m && m[f] ? m[f][0] : undefined);
const sub = (m, f) => (m && m[f] ? pbDecode(m[f][0]) : {});
const text = (b) => (b ? new TextDecoder().decode(b) : '');
const randId = () => (crypto.getRandomValues(new Uint32Array(1))[0] || 1);
const toHex = (u8) => Array.from(u8, (b) => b.toString(16).padStart(2, '0')).join(' ');
const hexId = (n) => '!' + (n >>> 0).toString(16).padStart(8, '0');
// Never print the bridge token in the log
const redact = (url) => url.replace(/([?&]token=)[^&]*/i, '$1••••');

/* ============================================================
   UI HELPERS
   ============================================================ */
const $ = (id) => document.getElementById(id);

function log(msg) {
  $('log').textContent = `[${new Date().toLocaleTimeString()}] ${msg}\n` + $('log').textContent;
}

function nodeLabel(num) {
  const n = state.nodes.get(num);
  return n?.long ? `${n.long} (${hexId(num)})` : hexId(num);
}

function setRadioStatus(mode) {
  const map = { off: ['Radio: off', 'disconnected'], connecting: ['Radio: connecting…', 'connecting'], ready: ['Radio: ready', 'connected'] };
  $('statusBadge').textContent = map[mode][0];
  $('statusBadge').className = `badge ${map[mode][1]}`;
  $('connectBtn').disabled = mode !== 'off';
  $('disconnectBtn').disabled = mode === 'off';
  $('addChannelBtn').disabled = mode !== 'ready';
  updateSendUi();
}

function setMqttStatus(mode) {
  const map = { off: ['MQTT: off', 'off'], connecting: ['MQTT: connecting…', 'connecting'],
                ready: ['MQTT: connected', 'connected'], error: ['MQTT: error', 'error'] };
  $('mqttBadge').textContent = map[mode][0];
  $('mqttBadge').className = `badge ${map[mode][1]}${$('mqttEnable').checked ? '' : ' hidden'}`;
  const busy = mode === 'connecting' || mode === 'ready' || mode === 'error';
  $('mqttConnectBtn').disabled = mode === 'connecting' || mode === 'ready';
  $('mqttDisconnectBtn').disabled = !busy;
  updateSendUi();
}

const radioCanSend = () => !!(state.ready && state.activeChannel);
const mqttCanSend = () => $('mqttEnable').checked && state.mqtt.connected;

function updateSendUi() {
  const targets = [];
  if (radioCanSend()) targets.push(`radio (${state.activeChannel.name})`);
  if (mqttCanSend()) targets.push(`MQTT (${state.mqtt.channelName})`);
  $('sendTargets').textContent = targets.join(' + ') || 'nothing connected';
  const can = targets.length > 0;
  $('sendBtn').disabled = !can;
  $('plainBtn').disabled = !can;
}

/* ============================================================
   BLUETOOTH: GATT queue + read loop
   ============================================================ */
let gattQueue = Promise.resolve();
function gatt(op) {
  const p = gattQueue.then(op);
  gattQueue = p.catch(() => {});
  return p;
}

function writeToRadio(bytes) {
  if ($('debugHex').checked) log(`ToRadio bytes (${bytes.length}): ${toHex(bytes)}`);
  const c = state.toRadio;
  return gatt(() => (c.writeValueWithResponse ? c.writeValueWithResponse(bytes) : c.writeValue(bytes)));
}

async function drain() {
  if (state.draining || !state.fromRadio) return;
  state.draining = true;
  try {
    for (let n = 0; n < 500; n++) {
      const dv = await gatt(() => state.fromRadio.readValue());
      if (dv.byteLength === 0) break;
      handleFromRadio(new Uint8Array(dv.buffer, dv.byteOffset, dv.byteLength));
    }
  } catch (err) {
    if (state.device?.gatt.connected) log(`Read error: ${err.message}`);
  } finally {
    state.draining = false;
  }
}

/* ============================================================
   BLUETOOTH: CONNECT + HANDSHAKE
   ============================================================ */
async function connect() {
  if (!navigator.bluetooth) return log('Web Bluetooth is not supported in this browser.');
  try {
    log('Searching for Meshtastic device...');
    state.device = await navigator.bluetooth.requestDevice({ filters: [{ services: [UUID.service] }] });
    state.device.addEventListener('gattserverdisconnected', onDisconnected);
    $('deviceName').textContent = state.device.name || '(unnamed)';
    setRadioStatus('connecting');

    log(`Connecting to ${state.device.name}...`);
    const server = await state.device.gatt.connect();
    const service = await server.getPrimaryService(UUID.service);
    state.toRadio = await service.getCharacteristic(UUID.toRadio);
    state.fromRadio = await service.getCharacteristic(UUID.fromRadio);
    state.fromNum = await service.getCharacteristic(UUID.fromNum);
    log('Bluetooth connected.');

    try {
      await gatt(() => state.fromNum.startNotifications());
      state.fromNum.addEventListener('characteristicvaluechanged', () => drain());
    } catch (err) {
      log(`Notifications unavailable (${err.message}), using polling only.`);
    }

    await startConfig();
    state.pollTimer = setInterval(drain, 2000);
  } catch (err) {
    log(`Connect failed: ${err.message}`);
    if (state.device?.gatt.connected) state.device.gatt.disconnect();
    else onDisconnected();
  }
}

async function startConfig() {
  state.ready = false;
  state.channels.clear();
  state.configId = randId();
  log('Requesting device configuration...');
  await writeToRadio(new PbWriter().uint(3, state.configId).done()); // ToRadio.want_config_id
  await drain();
}

function disconnect() {
  if (state.device?.gatt.connected) state.device.gatt.disconnect();
}

function onDisconnected() {
  clearInterval(state.pollTimer);
  Object.assign(state, { toRadio: null, fromRadio: null, fromNum: null, ready: false, draining: false });
  for (const p of state.pending.values()) clearTimeout(p.timer);
  state.pending.clear();
  log('Device disconnected.');
  setRadioStatus('off');
}

/* ============================================================
   BLUETOOTH: INCOMING DATA
   ============================================================ */
function handleFromRadio(buf) {
  let m;
  try { m = pbDecode(buf); } catch (err) { return log(`Could not decode packet: ${err.message}`); }

  if (m[2]) handlePacket(sub(m, 2));                      // packet
  if (m[3]) {                                              // my_info
    state.myNodeNum = first(sub(m, 3), 1);
    $('myNode').textContent = nodeLabel(state.myNodeNum);
    refreshMqttNode();
  }
  if (m[4]) {                                              // node_info
    const ni = sub(m, 4);
    const num = first(ni, 1);
    const user = sub(ni, 2);
    if (num !== undefined && user[2]) {
      state.nodes.set(num, { long: text(first(user, 2)), short: text(first(user, 3)) });
      if (num === state.myNodeNum) $('myNode').textContent = nodeLabel(num);
    }
  }
  if (m[5]) handleConfig(sub(m, 5));                       // config
  if (m[10]) handleChannel(sub(m, 10));                    // channel
  if (m[8]) log('Device reports it rebooted.');            // rebooted
  if (m[7] && first(m, 7) === state.configId) {            // config_complete_id
    state.ready = true;
    const list = [...state.channels.values()].map((c) => `${c.index}:${c.name}`).join(', ');
    log(`Device ready. Channels on radio -> ${list || 'none'}`);
    setRadioStatus('ready');
  }
}

function handleConfig(cfg) {
  if (!cfg[6]) return;                       // Config.lora
  const lora = sub(cfg, 6);
  const region = first(lora, 7) ?? 0;        // region (0 = UNSET, 1 = US)
  const txEnabled = first(lora, 9) ?? 0;     // tx_enabled
  log(`LoRa: region=${region === 1 ? 'US' : region}, tx_enabled=${txEnabled ? 'yes' : 'NO'}`);
  if (region === 0) log('⚠️ LoRa region is UNSET. Set it to US in the Meshtastic app.');
  if (!txEnabled) log('⚠️ Transmit is DISABLED on this radio. Enable it in LoRa settings.');
}

function handleChannel(ch) {
  const index = first(ch, 1) ?? 0;
  const role = first(ch, 3) ?? 0;            // 0 DISABLED, 1 PRIMARY, 2 SECONDARY
  const name = text(first(sub(ch, 2), 3));
  if (role === 0) state.channels.delete(index);
  else state.channels.set(index, { index, role, name: name || (index === 0 ? 'Primary (default)' : '(unnamed)') });

  if (!state.activeChannel && name.toUpperCase() === 'SENG3240') state.activeChannel = state.channels.get(index);
  if (state.activeChannel?.index === index) state.activeChannel = state.channels.get(index) || null;
  renderChannels();
}

function handlePacket(mp) {
  const from = first(mp, 1);
  const id = first(mp, 6);
  const channel = first(mp, 3) ?? 0;
  if (!mp[4]) return; // still encrypted = not for a channel we have
  const data = sub(mp, 4);
  const port = first(data, 1) ?? 0;
  const payload = first(data, 2) || new Uint8Array();

  if (port === PORT.TEXT) {
    if (id && state.seenIds.has(id)) return;
    if (id) state.seenIds.add(id);
    const chName = state.channels.get(channel)?.name ?? `index ${channel}`;
    addMessage({ dir: 'in', who: nodeLabel(from), via: `radio · ${chName}`, body: text(payload) });
  } else if (port === PORT.ROUTING) {
    handleRouting(from, first(data, 6), pbDecode(payload)); // Data.request_id
  }
}

function handleRouting(from, requestId, routing) {
  const p = state.pending.get(requestId);
  if (!p) return;
  clearTimeout(p.timer);
  state.pending.delete(requestId);
  const err = first(routing, 3) ?? 0;

  if (p.kind === 'admin') {
    if (err === 0) { log('✅ Channel saved to device. Reloading channels...'); setTimeout(startConfig, 1000); }
    else log(`❌ Device rejected channel change: ${ROUTING_ERRORS[err] || err}`);
    return;
  }

  if (err === 0) {
    setLine(p.entry, 'radio', 'ok', (from === 0 || from === state.myNodeNum)
      ? '✅ Radio: transmitted, and another radio rebroadcast it'
      : `✅ Radio: ACK from ${nodeLabel(from)}`);
  } else if (err === 5) {
    setLine(p.entry, 'radio', 'warn', '⚠️ Radio: transmitted, no relay heard (delivery unconfirmed)');
  } else {
    setLine(p.entry, 'radio', 'err', `❌ Radio error: ${ROUTING_ERRORS[err] || 'code ' + err}`);
  }
}

/* ============================================================
   CHANNELS
   ============================================================ */
function renderChannels() {
  const list = $('channelList');
  list.innerHTML = '';
  const chans = [...state.channels.values()].sort((a, b) => a.index - b.index);
  if (!chans.length) list.innerHTML = '<li class="empty">No channels loaded</li>';
  for (const ch of chans) {
    const li = document.createElement('li');
    li.className = state.activeChannel?.index === ch.index ? 'active' : '';
    li.textContent = `${ch.name} (index ${ch.index}${ch.role === 1 ? ', primary' : ''})`;
    li.onclick = () => { state.activeChannel = ch; renderChannels(); log(`Active channel: ${ch.name} (index ${ch.index})`); };
    list.appendChild(li);
  }
  $('activeChannel').textContent = state.activeChannel
    ? `${state.activeChannel.name} (index ${state.activeChannel.index})` : 'none';
  updateSendUi();
}

async function addChannelToDevice() {
  const name = $('newChName').value.trim();
  const index = parseInt($('newChIndex').value, 10);
  let psk;
  try { psk = Uint8Array.from(atob($('newChPsk').value.trim()), (c) => c.charCodeAt(0)); }
  catch { return log('PSK is not valid Base64.'); }

  if (!name || name.length > 11) return log('Channel name must be 1–11 characters.');
  if (!(index >= 1 && index <= 7)) return log('Slot index must be 1–7 (0 is the primary channel).');
  if (![1, 16, 32].includes(psk.length)) return log(`PSK must decode to 1, 16, or 32 bytes (got ${psk.length}).`);
  if (state.channels.has(index) &&
      !confirm(`Slot ${index} already holds "${state.channels.get(index).name}". Overwrite it?`)) return;

  const settings = new PbWriter().bytes(2, psk).string(3, name);
  const channel = new PbWriter().uint(1, index).msg(2, settings).uint(3, 2);
  const admin = new PbWriter().msg(33, channel);                             // AdminMessage.set_channel
  const data = new PbWriter().uint(1, PORT.ADMIN).bytes(2, admin.done()).bool(3, true);
  const id = randId();
  const packet = new PbWriter().fixed32(2, state.myNodeNum).msg(4, data).fixed32(6, id).bool(10, true);

  state.pending.set(id, {
    kind: 'admin',
    timer: setTimeout(() => { state.pending.delete(id); log('No reply to channel change. Reconnect to check.'); }, 15000),
  });
  try {
    await writeToRadio(new PbWriter().msg(1, packet).done());
    log(`Saving channel "${name}" to slot ${index}...`);
  } catch (err) {
    log(`Channel write failed: ${err.message}`);
  }
}

/* ============================================================
   MQTT (OPTIONAL)
   ============================================================ */
// Only non-secret fields are ever saved. Bridge URL (token), password and PSK are not.
const MQTT_FIELDS = ['mqttUser', 'rootTopic', 'mqttChannel'];

function expandPsk(b64) {
  let raw;
  try { raw = Uint8Array.from(atob(b64.trim()), (c) => c.charCodeAt(0)); }
  catch { throw new Error('PSK is not valid Base64'); }
  if (raw.length === 1) {
    if (raw[0] === 0) throw new Error('PSK 0 means no encryption; not supported');
    const k = Uint8Array.from(DEFAULT_KEY);
    k[15] = (k[15] + raw[0] - 1) & 0xff;
    return k;
  }
  if (raw.length !== 16 && raw.length !== 32) throw new Error(`PSK must be 16 or 32 bytes (got ${raw.length})`);
  return raw;
}

function channelHash(name, key) {
  let h = 0;
  for (const b of new TextEncoder().encode(name)) h ^= b;
  for (const b of key) h ^= b;
  return h & 0xff;
}

async function aesCtr(data, packetId, fromNum) {
  const iv = new Uint8Array(16);
  const dv = new DataView(iv.buffer);
  dv.setUint32(0, packetId >>> 0, true);
  dv.setUint32(8, fromNum >>> 0, true);
  const out = await crypto.subtle.encrypt({ name: 'AES-CTR', counter: iv, length: 64 }, state.mqtt.cryptoKey, data);
  return new Uint8Array(out); // CTR: encrypt == decrypt
}

function refreshMqttNode() {
  const m = state.mqtt;
  if (state.myNodeNum) m.nodeNum = state.myNodeNum >>> 0;
  else if (!m.nodeNum) {
    m.nodeNum = Number(localStorage.getItem('mqttNodeNum')) || ((randId() | 0x80000000) >>> 0);
    localStorage.setItem('mqttNodeNum', m.nodeNum);
  }
  $('mqttNode').textContent = hexId(m.nodeNum);
}

function saveMqttSettings() {
  if (!$('mqttRemember').checked) return;
  for (const id of MQTT_FIELDS) localStorage.setItem(`mqtt_${id}`, $(id).value);
}
function loadMqttSettings() {
  // Clean up secrets saved by older versions of this app
  for (const old of ['brokerUrl', 'mqttPass', 'mqttPsk']) localStorage.removeItem(`mqtt_${old}`);
  for (const id of MQTT_FIELDS) {
    const v = localStorage.getItem(`mqtt_${id}`);
    if (v !== null) $(id).value = v;
  }
  $('mqttEnable').checked = localStorage.getItem('mqtt_enabled') === '1';
  toggleMqttUi();
}

function toggleMqttUi() {
  const on = $('mqttEnable').checked;
  localStorage.setItem('mqtt_enabled', on ? '1' : '0');
  $('mqttSettings').classList.toggle('hidden', !on);
  $('mqttBadge').classList.toggle('hidden', !on);
  if (!on && state.mqtt.client) mqttDisconnect();
  updateSendUi();
}

async function mqttConnect() {
  if (typeof mqtt === 'undefined') return log('MQTT library failed to load. Check your internet connection.');
  const url = $('brokerUrl').value.trim();
  if (!/^wss:\/\//.test(url)) return log('MQTT: the bridge URL must start with wss://');
  const m = state.mqtt;
  try {
    m.channelName = $('mqttChannel').value.trim();
    if (!m.channelName) return log('Enter the MQTT channel name.');
    const key = expandPsk($('mqttPsk').value);
    m.cryptoKey = await crypto.subtle.importKey('raw', key, 'AES-CTR', false, ['encrypt']);
    m.channelHash = channelHash(m.channelName, key);
  } catch (err) { return log(`MQTT: ${err.message}`); }

  if (m.client) m.client.end(true);
  m.topicBase = `${$('rootTopic').value.trim().replace(/\/+$/, '')}/2/e/${m.channelName}`;
  refreshMqttNode();
  saveMqttSettings();
  setMqttStatus('connecting');
  log(`MQTT: connecting to ${redact(url)} as ${hexId(m.nodeNum)}...`);

  m.client = mqtt.connect(url, {
    username: $('mqttUser').value.trim(), password: $('mqttPass').value.trim(),
    clientId: `meshweb_${Math.random().toString(16).slice(2, 10)}`,
    protocolVersion: 4, reconnectPeriod: 5000, connectTimeout: 10000,
  });

  m.client.on('connect', () => {
    m.connected = true;
    setMqttStatus('ready');
    const topic = `${m.topicBase}/#`;
    m.client.subscribe(topic, (err) => log(err ? `MQTT subscribe failed: ${err.message}` : `MQTT: subscribed to ${topic}`));
  });
  m.client.on('message', (topic, payload) => onMqttMessage(new Uint8Array(payload)));
  m.client.on('error', (err) => {
    log(`MQTT error: ${err.message}`);
    setMqttStatus('error');
    // A login rejection will not fix itself by retrying
    if (/username|password|authoriz/i.test(err.message)) { m.client?.end(true); }
  });
  m.client.on('reconnect', () => log('MQTT: retrying...'));
  m.client.on('offline', () => { if (m.connected) log('MQTT: connection lost, retrying...'); m.connected = false; updateSendUi(); });
  m.client.on('close', () => {
    if (!m.connected) log('MQTT: connection attempt closed (no reply from broker)');
    m.connected = false; updateSendUi();
  });
}

function mqttDisconnect() {
  const m = state.mqtt;
  m.client?.end(true);
  m.client = null;
  m.connected = false;
  log('MQTT: disconnected.');
  setMqttStatus('off');
}

async function onMqttMessage(buf) {
  const m = state.mqtt;
  let env, mp;
  try { env = pbDecode(buf); mp = pbDecode(first(env, 1) || new Uint8Array()); }
  catch { return; }

  const from = first(mp, 1) >>> 0, id = first(mp, 6) >>> 0;
  if (!id) return;

  if (state.myIds.has(id)) {
    const e = state.messages.find((x) => x.id === id);
    if (e && e.lines.mqtt?.kind !== 'ok') {
      setLine(e, 'mqtt', 'ok', '✅ MQTT: broker echoed it back (published)');
      window.meshDashboardRefresh?.(); // pull the latest readings after a successful send
    }
    return;
  }
  if (state.seenIds.has(id)) return;

  let dataBytes = first(mp, 4);
  if (!dataBytes && first(mp, 5)) {
    if ((first(mp, 3) ?? 0) !== m.channelHash) return;
    dataBytes = await aesCtr(first(mp, 5), id, from);
  }
  if (!dataBytes) return;
  let data;
  try { data = pbDecode(dataBytes); } catch { return log(`MQTT: could not decrypt ${hexId(id)} (wrong PSK?)`); }
  if ((first(data, 1) ?? 0) !== PORT.TEXT) return;

  state.seenIds.add(id);
  addMessage({ dir: 'in', who: nodeLabel(from), via: `MQTT · ${m.channelName} · gw ${text(first(env, 3))}`, body: text(first(data, 2)) });
}

async function publishMqtt(msgText, id, entry) {
  const m = state.mqtt;
  try {
    const data = new PbWriter().uint(1, PORT.TEXT).bytes(2, new TextEncoder().encode(msgText)).done();
    const encrypted = await aesCtr(data, id, m.nodeNum);
    const packet = new PbWriter()
      .fixed32(1, m.nodeNum).fixed32(2, BROADCAST).uint(3, m.channelHash)
      .bytes(5, encrypted).fixed32(6, id).uint(9, 3).uint(15, 3);
    const envelope = new PbWriter()
      .msg(1, packet).string(2, m.channelName).string(3, hexId(m.nodeNum)).done();
    const topic = `${m.topicBase}/${hexId(m.nodeNum)}`;
    if ($('debugHex').checked) log(`MQTT bytes (${envelope.length}): ${toHex(envelope)}`);

    m.client.publish(topic, envelope, { qos: 0 }, (err) => {
      if (err) setLine(entry, 'mqtt', 'err', `❌ MQTT publish failed: ${err.message}`);
      else if (entry.lines.mqtt?.kind === 'wait') setLine(entry, 'mqtt', 'wait', '📤 MQTT: published, waiting for broker echo…');
    });
    log(`MQTT: published to ${topic} (packet ${hexId(id)})`);
  } catch (err) {
    setLine(entry, 'mqtt', 'err', `❌ MQTT error: ${err.message}`);
  }
}

/* ============================================================
   SEND (radio and/or MQTT)
   ============================================================ */
function parseValue(raw) {
  const lower = raw.toLowerCase();
  if (lower === 'true') return true;    // "True", "TRUE" -> true
  if (lower === 'false') return false;
  if (raw !== '' && !isNaN(raw)) return Number(raw);
  return raw;
}

function buildMessage() {
  const variable = $('variable').value;
  const raw = $('value').value.trim();
  return JSON.stringify({
    node_id: $('nodeId').value.trim().toLowerCase(),
    timestamp: new Date().toISOString().replace(/\.\d{3}Z$/, 'Z'),
    data_packs: [{ variable, value: variable === 'verification_key' ? raw : parseValue(raw) }],
  });
}

function updatePreview() {
  const msg = buildMessage();
  const n = new TextEncoder().encode(msg).length;
  $('preview').textContent = msg;
  $('byteCount').textContent = n;
  $('byteCount').className = n > MAX_PAYLOAD_BYTES ? 'over' : '';
}

function buildRadioPacket(msgText, channelIndex, id) {
  const data = new PbWriter().uint(1, PORT.TEXT).bytes(2, new TextEncoder().encode(msgText));
  const packet = new PbWriter()
    .fixed32(2, BROADCAST).uint(3, channelIndex).msg(4, data).fixed32(6, id).bool(10, true);
  return new PbWriter().msg(1, packet).done();
}

async function sendText(msg, label) {
  if (new TextEncoder().encode(msg).length > MAX_PAYLOAD_BYTES) return log('Message is over 237 bytes.');
  const useRadio = radioCanSend(), useMqtt = mqttCanSend();
  if (!useRadio && !useMqtt) return log('Connect the radio or MQTT first.');

  const id = randId();
  state.myIds.add(id);
  state.seenIds.add(id);
  const via = [useRadio && `radio · ${state.activeChannel.name}`, useMqtt && `MQTT · ${state.mqtt.channelName}`]
    .filter(Boolean).join(' + ');
  const entry = addMessage({ dir: 'out', id, who: 'You', via, body: msg });

  if (useRadio) {
    setLine(entry, 'radio', 'wait', '📤 Radio: sent, waiting for result…');
    state.pending.set(id, {
      kind: 'text', entry,
      timer: setTimeout(() => { state.pending.delete(id); setLine(entry, 'radio', 'warn', '⏳ Radio: no result after 60 s'); }, ACK_TIMEOUT_MS),
    });
    try {
      await writeToRadio(buildRadioPacket(msg, state.activeChannel.index, id));
      log(`${label} sent on radio ${state.activeChannel.name} (packet ${hexId(id)})`);
    } catch (err) {
      clearTimeout(state.pending.get(id)?.timer);
      state.pending.delete(id);
      setLine(entry, 'radio', 'err', `❌ Bluetooth write failed: ${err.message}`);
    }
  }

  if (useMqtt) {
    setLine(entry, 'mqtt', 'wait', '📤 MQTT: publishing…');
    await publishMqtt(msg, id, entry);
  }
}

async function sendMessage() {
  if (!$('nodeId').value.trim()) return log('Enter a node ID.');
  if ($('value').value.trim() === '') return log('Enter a value.');
  await sendText(buildMessage(), 'JSON');
  updatePreview();
}

async function sendPlain() {
  const msg = $('plainText').value.trim();
  if (!msg) return log('Enter some text to send.');
  await sendText(msg, 'Plain text');
}

/* ============================================================
   MESSAGE LIST
   ============================================================ */
function addMessage(m) {
  m.time = new Date().toLocaleTimeString();
  m.lines = {};
  state.messages.unshift(m);
  if (state.messages.length > 200) state.messages.pop();
  renderMessages();
  return m;
}
function setLine(entry, key, kind, status) { entry.lines[key] = { kind, status }; renderMessages(); }

function renderMessages() {
  const list = $('messageList');
  list.innerHTML = '';
  if (!state.messages.length) list.innerHTML = '<li class="empty">No messages yet</li>';
  for (const m of state.messages) {
    const li = document.createElement('li');
    li.className = m.dir;
    const meta = document.createElement('div');
    meta.className = 'meta';
    meta.textContent = `${m.time} · ${m.who} · ${m.via}`;
    const body = document.createElement('div');
    body.className = 'body';
    body.textContent = m.body;
    li.append(meta, body);
    for (const line of Object.values(m.lines)) {
      const s = document.createElement('div');
      s.className = `status ${line.kind}`;
      s.textContent = line.status;
      li.appendChild(s);
    }
    list.appendChild(li);
  }
}

/* ============================================================
   WIRE UP
   ============================================================ */
$('connectBtn').onclick = connect;
$('disconnectBtn').onclick = disconnect;
$('addChannelBtn').onclick = addChannelToDevice;
$('sendBtn').onclick = sendMessage;
$('plainBtn').onclick = sendPlain;
$('mqttEnable').onchange = toggleMqttUi;
$('mqttConnectBtn').onclick = mqttConnect;
$('mqttDisconnectBtn').onclick = mqttDisconnect;
$('mqttForgetBtn').onclick = () => {
  for (const id of MQTT_FIELDS) localStorage.removeItem(`mqtt_${id}`);
  $('mqttPsk').value = '';
  $('mqttPass').value = '';
  $('brokerUrl').value = '';
  log('Saved MQTT settings cleared from this browser.');
};
['nodeId', 'variable', 'value'].forEach((id) => {
  $(id).addEventListener('input', updatePreview);
  $(id).addEventListener('change', updatePreview);
});
$('nodeId').value = localStorage.getItem('nodeId') || '';
$('nodeId').addEventListener('change', () => localStorage.setItem('nodeId', $('nodeId').value.trim()));

loadMqttSettings();
setRadioStatus('off');
setMqttStatus('off');
updatePreview();
