(() => {
  'use strict';
  const root = document.getElementById('mesh-dashboard');
  if (!root || root.dataset.ready) return;
  root.dataset.ready = 'true';
  const endpoint = 'https://nodered.nicktorstenson.com/sensor-api';
  const fields = [
    ['is_at_school', 'At school'], ['door_open', 'Door'], ['air_quality', 'Air quality'],
    ['ambient_temperature', 'Ambient temperature'], ['temperature', 'Temperature'],
    ['ambient_humidity', 'Ambient humidity'], ['barometric_pressure', 'Barometric pressure'],
    ['soil_humidity', 'Soil moisture 1'], ['soil_humidity_2', 'Soil moisture 2'],
    ['light_level', 'Light level'], ['grade', 'Grade'], ['verification_key', 'Verification key']
  ];
  const number = new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 });
  const time = new Intl.DateTimeFormat(undefined, { dateStyle: 'medium', timeStyle: 'short' });
  function display(key, value) {
    if (value == null || value === '') return 'No reading yet';
    if (key === 'verification_key') return 'Received (hidden)';
    if (key === 'is_at_school' || key === 'door_open') {
      const v = String(value).trim().toLowerCase();
      if (v === 'true' || v === '1') return key === 'is_at_school' ? 'At school' : 'Open';
      if (v === 'false' || v === '0') return key === 'is_at_school' ? 'Not at school' : 'Closed';
    }
    if (typeof value === 'number' && Number.isFinite(value)) return number.format(value);
    if (typeof value === 'string' || typeof value === 'boolean') return String(value);
    return 'Unrecognized reading';
  }
  function element(tag, className, text) {
    const el = document.createElement(tag);
    if (className) el.className = className;
    if (text !== undefined) el.textContent = text;
    return el;
  }
  root.setAttribute('aria-labelledby', 'mesh-dash-title');
  const head = element('div', 'md-head');
  const title = element('h2', '', 'SENG3240 Sensor Dashboard');
  title.id = 'mesh-dash-title';
  const refresh = element('button', 'md-refresh', 'Refresh readings');
  refresh.type = 'button';
  head.append(title, refresh);
  const status = element('p', 'md-status', 'Loading class readings…');
  status.setAttribute('role', 'status');
  const grid = element('dl', 'md-grid');
  const cards = fields.map(([key, label]) => {
    const card = element('div', 'md-card');
    const value = element('dd', 'md-value', '—');
    const meta = element('dd', 'md-meta', '');
    card.append(element('dt', '', label), value, meta);
    grid.append(card);
    return { key, value, meta };
  });
  root.append(head, status, grid);
  let busy = false, lastSuccess = null;
  async function load() {
    if (busy) return;
    busy = true;
    refresh.disabled = true;
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 8000);
    try {
      const response = await fetch(endpoint, { cache: 'no-store', signal: controller.signal });
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      const data = await response.json();
      if (!data || !data.values || typeof data.values !== 'object' || Array.isArray(data.values)) {
        throw new Error('Unexpected API response');
      }
      for (const { key, value, meta } of cards) {
        const raw = data.values[key];
        value.textContent = display(key, raw);
        value.classList.toggle('md-missing', raw == null || raw === '');
        const source = data.meta?.[key];
        const when = typeof source?.timestamp === 'string' ? new Date(source.timestamp) : null;
        meta.textContent = [
          typeof source?.node_id === 'string' ? `Node: ${source.node_id}` : '',
          when && Number.isFinite(when.getTime()) ? `Reported: ${time.format(when)}` : ''
        ].filter(Boolean).join(' · ');
      }
      lastSuccess = new Date();
      status.textContent = `API checked at ${lastSuccess.toLocaleTimeString()} · Refreshes every 15 seconds while this tab is visible`;
    } catch (error) {
      const reason = error.name === 'AbortError' ? 'request timed out' :
        /^(HTTP \d+|Unexpected API response)$/.test(error.message) ? error.message : 'network or browser access error';
      status.textContent = lastSuccess
        ? `Refresh failed (${reason}). Showing readings from the last successful check at ${lastSuccess.toLocaleTimeString()}.`
        : `Could not load readings (${reason}). Try Refresh readings.`;
    } finally {
      clearTimeout(timeout);
      refresh.disabled = false;
      busy = false;
    }
  }
  refresh.addEventListener('click', load);
  // app.js calls this after a send is confirmed, so your new reading shows up
  window.meshDashboardRefresh = () => setTimeout(() => void load(), 3000);
  setInterval(() => { if (!document.hidden) void load(); }, 15000);
  void load();
})();
