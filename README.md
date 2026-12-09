# Mesh BLE Messenger

Browser app for Meshtastic radios (tested with a SenseCAP T1000-E).

- **Bluetooth:** connect, load channels from the radio, send formatted JSON or plain text, see received messages.
- **MQTT (optional):** tick "Enable" to also publish/receive over a wss:// MQTT bridge.
  When both are on, one Send goes out over LoRa and MQTT with the same packet ID.

Open in Chrome or Edge (Windows/Android). The channel PSK is typed into the page and
saved only in your browser; it is not stored in this repo.
