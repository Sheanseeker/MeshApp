# Mesh BLE Messenger

Browser app for Meshtastic radios (tested with a SenseCAP T1000-E).

- **Dashboard:** live SENG3240 readings from the class sensor API, refreshed every 15 seconds.
- **Bluetooth:** connect, load channels from the radio, send formatted JSON or plain text.
- **MQTT (optional):** tick Enable to also publish/receive through a wss:// bridge.

Secrets (bridge token, MQTT password, channel PSK) are typed into the page and are never
stored in this repo or saved in the browser.
