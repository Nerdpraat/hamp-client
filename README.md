# HA Multiplayer Client

Home Assistant custom integration that pushes selected device readings to an
Energy Hub / HA Multiplayer server over the version 2 WebSocket ingest protocol.

## About

The client connects to `/ws/ingest`, authenticates with a site API key, receives
the server's device catalogue in the `hello` message, declares the configured
device instances with `config`, and then sends readings as `states`.

The protocol is documented in
[`docs/protocol.md`](custom_components/ha_multiplayer_client/docs/protocol.md),
with JSON schemas and example conversations under `docs/protocol/`.

## Installation

### HACS

1. Add this repository to HACS as a custom integration.
2. Search for "HA Multiplayer Client".
3. Install it and restart Home Assistant.

### Manual

Copy the `custom_components/ha_multiplayer_client` folder (including `docs/`)
into your Home Assistant `config/custom_components/` directory, then restart.

## Requirements

- A server speaking protocol version 2 on `ws://` or `wss://.../ws/ingest`.
- A site API key from the server's `auth.yaml`.
- Home Assistant 2026.11.3 or newer.

## Configuration

1. Go to **Settings > Devices & Services > Integrations**.
2. Click **Add Integration** and search for "HA Multiplayer Client".
3. Enter:
   - **Server URL**: `ws://host:port/ws/ingest` or
     `wss://host/ws/ingest`. If the path is empty or `/`, `/ws/ingest` is
     appended automatically.
   - **API Key**: the site key. It is sent as
     `Authorization: Bearer <key>` on the WebSocket handshake.
4. The integration opens the socket and requires a valid version 2 `hello`
   before continuing. A wrong URL, unreachable server, rejected key, or
   unsupported protocol version keeps you on the form with an error.

There is no Site ID field and no separate `devices.yaml` fetch. The device
catalogue comes from the server's `hello` message.

## Devices

Submit saves the connection after validation. Multiple servers can be configured,
with one connection per normalized server URL. Manage devices separately for each hub.

Open **Settings > Devices & Services > Integrations > HA Multiplayer Client**.
Expand the hub to see the configured devices. Existing device mappings are
migrated automatically when Home Assistant restarts; do not remove and re-add
the integration.

- Click **Add device** and choose a type from the server’s live catalogue.
- Add multiple instances of the same type.
- Accept the default device name or enter your own.
- Fill in optional fields using the server-provided Home Assistant selectors.
  Entity selectors track an entity; number, select and boolean selectors send static values.
- A device with no selected sensors is saved in the config entry but omitted
  from the outgoing `config`, so the server never receives an invalid instance.
- Edit or remove a device directly from its row. If its type is no longer in the
  catalogue, you can still remove it.

## Catalogue refresh

The native device flow uses the catalogue from the server’s WebSocket `hello`.
It caches the most recent catalogue for offline configuration and does not open a
second connection alongside the running client.

## Updates

There is no update interval setting and no polling loop.

- Readings are sent whenever a configured entity changes.
- Each change is sent immediately as a `states` item with key
  `<instance_id>.<sensor_id>`.
- Values are converted to the unit the server expects for that sensor
  (for example kW to W, or Wh to kWh).
- After a reconnect or a mapping change, the client sends `config` and, once
  accepted, sends a fresh snapshot of all current numeric values, including zero.
  The entity does not need to change first.
- The latest entity values are also resent once per minute so charts have no gaps.
- Static values are sent on submission or change, not in periodic snapshots.
  Pending changes are retried after reconnect; uncertain delivery may duplicate a value.
- Non-numeric, `unknown`, `unavailable`, and non-finite states are skipped.

## Connection behaviour

- Authentication uses the bearer header, never a query parameter.
- Reconnects use exponential backoff from 1 s to 60 s with jitter.
- A server close code `4000` (another client replaced this one) waits at least
  60 s.
- An invalid API key is retried no faster than every 5 minutes.
- Server `ack`, `error`, and `ping` messages are handled; `ping` receives a
  `pong`.
- If the server reports unknown state keys, `config` is resent at most once per
  30 s.

## Troubleshooting

### Cannot connect

- Check the URL scheme is `ws://` or `wss://`.
- Check the server is reachable and the WebSocket endpoint is `/ws/ingest`.
- Check a firewall or reverse proxy is not blocking the upgrade.

### Invalid API key

- Confirm the key matches the site's entry in the server `auth.yaml`.
- The key is validated during setup and whenever Options reconnects.

### Unsupported version

The server must speak protocol version 2. See `docs/protocol.md`.

### No data sent

- Confirm at least one sensor is selected for the device.
- Confirm the entity reports a numeric state.
- Check the server logs for `invalid_config`, `unknown_keys`, or rejected
  readings.

## Development

```bash
python -m venv .venv
source .venv/bin/activate
pip install websockets voluptuous
```

Run the focused protocol checks with the Home Assistant test environment:

```bash
PYTHONPATH=. pytest tests/
```

## License

Apache License 2.0 - see [LICENSE](custom_components/ha_multiplayer_client/LICENSE)
for details.
