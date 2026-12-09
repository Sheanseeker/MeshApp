/* ============================================================
   Mesh BLE Messenger — v3
   Flow: Connect -> handshake (want_config) -> load channels
         -> build JSON -> send -> wait for mesh ACK
   v3 changes:
   - Honest delivery status: "no relay heard" is a warning, not a failure
   - Plain-text test send (compare 1:1 with the Android app)
   - Optional raw-byte logging + radio TX checks
   ============================================================ */
'use strict';

// ---- Meshtastic BLE service + characteristics ----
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

// Routing.Error codes -> [kind, label]
// For BROADCASTS, MAX_RETRANSMIT only means "my radio never heard anyone
// rebroadcast it". Nearby radios can still have received it.
const ROUTING_ERRORS = {
  1: 'NO_ROUTE', 2: 'GOT_NAK', 3: 'TIMEOUT', 4: 'NO_INTERFACE (radio not transmitting)',
  5: 'MAX_RETRANSMIT', 6: 'NO_CHANNEL (channel slot not found on radio)', 7: 'TOO_LARGE',
  8: 'NO_RESPONSE', 9: 'DUTY_CYCLE_LIMIT', 32: 'BAD_REQUEST', 33: 'NOT_AUTHORIZED',
};

// ---- App state ----
const state = {
  device: null, toRadio: null, fromRadio: null, fromNum: null,
  ready: false, configId: 0, myNodeNum: null, hopLimit: 3,
  channels: new Map(),   // index -> {index, name, role}
  nodes: new Map(),      // nodeNum -> {long, short}
  activeChannel: null,
  pending: new Map(),    // packetId -> {kind, entry, timer}
  messages: [],
  pollTimer: null, draining: false,
};

/* ============================================================
   MINIMAL PROTOBUF WRITER / READER
   ============================================================ */
class PbWriter {
  constructor() { this.b = []; }
  varint(n) {
    n = Number(n);
    while (n > 127) { this.b.push((n % 128) | 0x80); n = Math.floor(n / 128); }
    this.b.push(n);
    return this;
  }
  tag(field, wireType) { return this.varint(field * 8 + wireType); }
  uint(field, v)  { return this.tag(field, 0).varint(v); }
  bool(field, v)  { return v ? this.uint(field, 1) : this; }
  fixed32(field, v) {
    this.tag(field, 5); v = v >>> 0;
    this.b.push(v & 255, (v >>> 8) & 255, (v >>> 16) & 255, (v >>> 24) & 255);
    return this;
  }
  bytes(field, arr) {
    this.tag(field, 2).varint(arr.length);
    for (const x of arr) this.b.push(x);
    return this;
  }
  string(field, s) { return this.bytes(field, new TextEncoder().encode(s)); }
  msg(field, w)    { return this.bytes(field, w.b); }
  done()           { return new Uint8Array(this.b); }
}

// Decodes any protobuf message into { fieldNumber: [values...] }
function pbDecode(buf) {
  const out = {};
  let i = 0;
  const readVarint = () => {
    let r = 0, m = 1, b;
    do { b = buf[i++]; r += (b & 0x7f) * m; m *= 128; } while (b & 0x80);
    return r;
  };
  while (i < buf.length) {
    const key = readVarint();
    const field = Math.floor(key / 8), wt = key & 7;
    let v;
    if (wt === 0) v = readVarint();
    else if (wt === 1) { v = buf.slice(i, i + 8); i += 8; }
    else if (wt === 2) { const len = readVarint(); v = buf.slice(i, i + len); i += len; }
    else if (wt === 5) { v = (buf[i] | (buf[i + 1] << 8) | (buf[i + 2] << 16) | (buf[i + 3] << 24)) >>> 0; i += 4; }
    else throw new Error(`Unsupported wire type ${wt}`);
    (out[field] ||= []).push(v);
  }
  return out;
}
const first = (m, f) => (m && m[f] ? m[f][0] : undefined);
const sub = (m, f) => (m && m[f] ? pbDecode(m[f][0]) : {});
const text = (bytes) => (bytes ? new TextDecoder().decode(bytes) : '');
const randId = () => (crypto.getRandomValues(new Uint32Array(1))[0] || 1);
const toHex = (u8) => Array.from(u8, (b) => b.toString(16).padStart(2, '0')).join(' ');

/* ============================================================
   UI HELPERS
   ============================================================ */
const $ = (id) => document.getElementById(id);

function log(msg) {
  const time = new Date().toLocaleTimeString();
  $('log').textContent = `[${time}] ${msg}\n` + $('log').textContent;
}

const hexId = (num) => '!' + (num >>> 0).toString(16).padStart(8, '0');
function nodeLabel(num) {
  const n = state.nodes.get(num);
  return n?.long ? `${n.long} (${hexId(num)})` : hexId(num);
}

function setStatus(mode) {
  const badge = $('statusBadge');
  const labels = { off: 'Disconnected', connecting: 'Connecting…', ready: 'Ready' };
  const classes = { off: 'disconnected', connecting: 'connecting', ready: 'connected' };
  badge.textContent = labels[mode];
  badge.className = `badge ${classes[mode]}`;
  $('connectBtn').disabled = mode !== 'off';
  $('disconnectBtn').disabled = mode === 'off';
  $('addChannelBtn').disabled = mode !== 'ready';
  updateSendButton();
}

function updateSendButton() {
  const can = state.ready && state.activeChannel;
  $('sendBtn').disabled = !can;
  $('plainBtn').disabled = !can;
}

/* ============================================================
   GATT QUEUE — Web Bluetooth only allows one operation at a time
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

// Read FromRadio until the device says it has nothing left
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
   STEP 1: CONNECT + HANDSHAKE
   ============================================================ */
async function connect() {
  if (!navigator.bluetooth) return log('Web Bluetooth is not supported in this browser.');
  try {
    log('Searching for Meshtastic device...');
    state.device = await navigator.bluetooth.requestDevice({ filters: [{ services: [UUID.service] }] });
    state.device.addEventListener('gattserverdisconnected', onDisconnected);
    $('deviceName').textContent = state.device.name || '(unnamed)';
    setStatus('connecting');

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
  setStatus('off');
}

/* ============================================================
   INCOMING DATA (FromRadio)
   ============================================================ */
function handleFromRadio(buf) {
  let m;
  try { m = pbDecode(buf); } catch (err) { return log(`Could not decode packet: ${err.message}`); }

  if (m[2]) handlePacket(sub(m, 2));                      // packet
  if (m[3]) {                                              // my_info
    state.myNodeNum = first(sub(m, 3), 1);
    $('myNode').textContent = nodeLabel(state.myNodeNum);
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
    setStatus('ready');
  }
}

function handleConfig(cfg) {
  if (!cfg[6]) return;                       // Config.lora
  const lora = sub(cfg, 6);
  const hop = first(lora, 8);                // hop_limit
  if (hop) state.hopLimit = hop;
  const region = first(lora, 7) ?? 0;        // region (0 = UNSET, 1 = US)
  const txEnabled = first(lora, 9) ?? 0;     // tx_enabled
  log(`LoRa: region=${region === 1 ? 'US' : region}, hop_limit=${state.hopLimit}, tx_enabled=${txEnabled ? 'yes' : 'NO'}`);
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
  const channel = first(mp, 3) ?? 0;
  if (!mp[4]) return; // still encrypted = not for a channel we have
  const data = sub(mp, 4);
  const port = first(data, 1) ?? 0;
  const payload = first(data, 2) || new Uint8Array();

  if (port === PORT.TEXT) {
    addMessage({ dir: 'in', channel, from, body: text(payload) });
  } else if (port === PORT.ROUTING) {
    handleRouting(from, first(data, 6), pbDecode(payload)); // Data.request_id
  }
}

function handleRouting(from, requestId, routing) {
  const p = state.pending.get(requestId);
  if (!p) return;
  clearTimeout(p.timer);
  state.pending.delete(requestId);
  const err = first(routing, 3) ?? 0; // Routing.error_reason

  if (p.kind === 'admin') {
    if (err === 0) {
      log('✅ Channel saved to device. Reloading channels...');
      setTimeout(startConfig, 1000);
    } else {
      log(`❌ Device rejected channel change: ${ROUTING_ERRORS[err] || err}`);
    }
    return;
  }

  // ---- Text message delivery status ----
  if (err === 0) {
    if (from === 0 || from === state.myNodeNum) {
      updateMessage(p.entry, 'ok', '✅ Transmitted, and another radio rebroadcast it');
    } else {
      updateMessage(p.entry, 'ok', `✅ ACK from ${nodeLabel(from)}`);
    }
  } else if (err === 5) {
    // Broadcast + no relay heard. The radio DID transmit it.
    updateMessage(p.entry, 'warn',
      '⚠️ Transmitted. No relay heard, so delivery is unconfirmed. Ask a classmate if it arrived.');
  } else {
    updateMessage(p.entry, 'err', `❌ Radio error: ${ROUTING_ERRORS[err] || 'code ' + err}`);
  }
}

/* ============================================================
   STEP 2: CHANNELS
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
  updateSendButton();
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

  const settings = new PbWriter().bytes(2, psk).string(3, name);             // ChannelSettings
  const channel = new PbWriter().uint(1, index).msg(2, settings).uint(3, 2);   // Channel, SECONDARY
  const admin = new PbWriter().msg(33, channel);                              // AdminMessage.set_channel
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
   STEP 3: FORMAT + SEND
   ============================================================ */
function buildMessage() {
  const raw = $('value').value.trim();
  const value = raw !== '' && !isNaN(raw) ? Number(raw) : raw;
  return JSON.stringify({
    node_id: $('nodeId').value.trim().toLowerCase(),
    timestamp: new Date().toISOString().replace(/\.\d{3}Z$/, 'Z'),
    data_packs: [{ variable: $('variable').value, value }],
  });
}

function updatePreview() {
  const msg = buildMessage();
  const bytes = new TextEncoder().encode(msg).length;
  $('preview').textContent = msg;
  $('byteCount').textContent = bytes;
  $('byteCount').className = bytes > MAX_PAYLOAD_BYTES ? 'over' : '';
}

// Matches how the official apps send a channel text message:
// to = broadcast, channel = local slot index, want_ack = true.
// hop_limit is left to the firmware default (same as official apps).
function buildTextPacket(msgText, channelIndex) {
  const id = randId();
  const data = new PbWriter().uint(1, PORT.TEXT).bytes(2, new TextEncoder().encode(msgText));
  const packet = new PbWriter()
    .fixed32(2, BROADCAST)   // to: everyone
    .uint(3, channelIndex)   // channel slot on this radio
    .msg(4, data)            // decoded
    .fixed32(6, id)          // id
    .bool(10, true);         // want_ack
  return { id, bytes: new PbWriter().msg(1, packet).done() };
}

// Shared send path for JSON and plain-text tests
async function sendText(msg, label) {
  if (!state.ready) return log('Wait until the device shows Ready.');
  if (new TextEncoder().encode(msg).length > MAX_PAYLOAD_BYTES) return log('Message is over 237 bytes.');

  const ch = state.activeChannel;
  const { id, bytes } = buildTextPacket(msg, ch.index);
  const entry = addMessage({ dir: 'out', channel: ch.index, body: msg, kind: 'wait',
                             status: '📤 Sent to radio, waiting for result…' });
  state.pending.set(id, {
    kind: 'text', entry,
    timer: setTimeout(() => {
      state.pending.delete(id);
      updateMessage(entry, 'warn', '⏳ No result from radio after 60 s. Delivery unconfirmed.');
    }, ACK_TIMEOUT_MS),
  });

  try {
    await writeToRadio(bytes);
    log(`${label} sent on ${ch.name} (index ${ch.index}, packet ${hexId(id)}): ${msg}`);
  } catch (err) {
    clearTimeout(state.pending.get(id)?.timer);
    state.pending.delete(id);
    updateMessage(entry, 'err', `❌ Bluetooth write failed: ${err.message}`);
  }
}

async function sendMessage() {
  if (!$('nodeId').value.trim()) return log('Enter a node ID.');
  if ($('value').value.trim() === '') return log('Enter a value.');
  await sendText(buildMessage(), 'JSON');
  updatePreview(); // refresh timestamp for next send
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
  state.messages.unshift(m);
  renderMessages();
  return m;
}
function updateMessage(m, kind, status) { m.kind = kind; m.status = status; renderMessages(); }

function renderMessages() {
  const list = $('messageList');
  list.innerHTML = '';
  if (!state.messages.length) list.innerHTML = '<li class="empty">No messages yet</li>';
  for (const m of state.messages) {
    const chName = state.channels.get(m.channel)?.name ?? `index ${m.channel}`;
    const li = document.createElement('li');
    li.className = m.dir;
    const who = m.dir === 'out' ? 'You' : nodeLabel(m.from);
    li.innerHTML = `<div class="meta"></div><div class="body"></div>${m.status ? '<div class="status"></div>' : ''}`;
    li.querySelector('.meta').textContent = `${m.time} · ${who} · ${chName}`;
    li.querySelector('.body').textContent = m.body;
    if (m.status) {
      const s = li.querySelector('.status');
      s.textContent = m.status;
      s.className = `status ${m.kind || ''}`;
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
['nodeId', 'variable', 'value'].forEach((id) => {
  $(id).addEventListener('input', updatePreview);
  $(id).addEventListener('change', updatePreview);
});
$('nodeId').value = localStorage.getItem('nodeId') || '';
$('nodeId').addEventListener('change', () => localStorage.setItem('nodeId', $('nodeId').value.trim()));

updatePreview();
