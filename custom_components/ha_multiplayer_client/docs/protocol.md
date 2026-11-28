# Energy Hub ingest protocol, version 2

A **client** pushes the readings of one site to the **server** over a single WebSocket. A client
needs only a WebSocket library and JSON. The catalogue uses native Home Assistant selector objects;
other clients can interpret these objects without using Home Assistant.

Shipped with this document:

| What | Where |
|---|---|
| JSON Schemas for every message | [`docs/protocol/schemas/`](protocol/schemas/) |
| Example conversations | [`docs/protocol/examples/`](protocol/examples/) |

The words MUST, SHOULD and MAY are used in the usual way.

## 1. Transport and authentication

* Endpoint: `GET /ws/ingest`, upgraded to a WebSocket (`wss://` in production). All frames are
  UTF-8 JSON **text** frames.
* Authentication: `Authorization: Bearer <site key>` on the handshake. The key is the site's entry
  in the server's `auth.yaml`. A wrong or missing key gives **HTTP 403** and the socket is never
  upgraded. Do not retry faster than every 5 minutes.
* One connection per key. A new connection replaces the old one, which is closed with code `4000`.
  A client that receives `4000` MUST wait at least 60 s before reconnecting, because another client
  uses the same key.
* Limits (also sent in `hello.limits`):
  * 256 KiB per frame, otherwise the server closes with code `1009`.
  * 1000 items per `states` message.
  * 100 messages per second, otherwise `error rate_limited` and the server closes with code `4429`.
* Liveness: send WebSocket protocol pings every 30 s. The application messages `ping` and `pong`
  exist for clients that cannot send protocol pings.

## 2. Message flow

```text
client connects with its key
server -> hello            version, site, server_time, limits, device catalogue
client -> config           which device instances exist and where their values come from
server -> ack (config)     or error (invalid_config)
client -> states ...       readings;  server -> ack (states) for each message
client -> config           at any time: replaces the previous config
```

* Unknown fields in any message MUST be ignored by both sides, so additive changes do not need a
  new version.
* A client MUST refuse a `hello` whose `version` it does not know. The server speaks exactly one
  version (2).

## 3. Messages from the server

### `hello`

```json
{"type": "hello", "version": 2,
 "site": {"id": "dru05", "name": "DRU05"},
 "server_time": 1795805160.2,
 "limits": {"max_message_bytes": 262144, "max_items_per_batch": 1000,
            "max_messages_per_second": 100, "max_instances": 100},
 "devices": [
   {"id": "battery", "name": "Battery", "description": "Home battery storage level and charge/discharge flow.",
    "category": "energy",
    "sensors": [
      {"id": "state_of_charge", "name": "State of Charge", "description": "Current battery percentage.",
       "kind": "gauge", "unit": "%",
       "selector": {"entity": {"domain": "sensor", "device_class": "battery"}}},
      {"id": "capacity", "name": "Capacity", "description": "Usable battery capacity in Wh.",
       "kind": "gauge", "unit": "Wh",
       "selector": {"number": {"min": 0, "max": 100000, "step": 0.1,
                               "unit_of_measurement": "Wh", "mode": "box"}}},
      {"id": "reserve", "name": "Reserve", "description": "Minimum reserve percentage.",
       "kind": "gauge", "unit": "%",
       "selector": {"number": {"min": 0, "max": 100, "step": 1, "mode": "slider"}}},
      {"id": "mode", "name": "Mode", "description": "Operating mode.",
       "kind": "gauge", "unit": "",
       "selector": {"select": {"options": ["auto", "manual"], "mode": "dropdown"}}},
      {"id": "enabled", "name": "Enabled", "description": "Enable operation.",
       "kind": "gauge", "unit": "", "selector": {"boolean": {}}}
    ]}
 ]}
```

* `devices` is the server-owned **catalogue**, not the client's instance registration. Server
  configuration supplies the catalogue; `devices.yaml` in this repository is only an example and
  is not fetched by the client. A client lets its user choose a device type and fill its slots.
* `kind`: `counter` is a cumulative meter that only increases (kWh, m3). `gauge` is an
  instantaneous numeric value (W, °C, %).
* `unit`: the unit the server expects for numeric readings. **The client converts entity readings
  to it before sending.** An empty unit means no conversion.
* `selector` is the native Home Assistant selector object, sent unchanged with its constraints and
  mode. Supported types are `entity`, `number` (box or slider), `select`, and `boolean`. Clients
  render the advertised type rather than inferring it from a description. Entity selectors register
  an entity source; number, select and boolean selectors register a static source. Invalid or
  unsupported selectors must be reported instead of producing a broken form or partial registration.
* `server_time` (Unix seconds) lets a client notice clock skew.

### `ack`

```json
{"type": "ack", "for": "config", "instances": 2, "sensors": 7,
 "removed": {"instances": ["battery-2"], "sensors": ["battery-1.power"]}}
```

```json
{"type": "ack", "for": "states", "accepted": 15, "rejected": 1, "unknown_keys": ["x.y"]}
```

* `unknown_keys` (at most 20) means the server does not know those keys. The client SHOULD send
  `config` again, at most once every 30 s.
* `rejected` counts dropped items: invalid value or selector constraint, unknown key, a timestamp
  more than 1 h old or more than 60 s in the future, or an out-of-order timestamp.
* The server MUST send exactly one `states` ACK for each well-formed `states` message (including
  messages with individually rejected items), in receive order. There is no message ID:
  clients MUST match ACKs to all sent `states` messages in order, including ordinary entity batches
  and static updates.
* A single-item static update is confirmed only by its own `accepted: 1`, `rejected: 0` ACK without
  a rejection indication. An error instead of a states ACK, or connection loss before that ACK,
  leaves delivery uncertain; do not let a later ACK confirm the wrong message.

### `error`

```json
{"type": "error", "code": "invalid_config", "message": "unknown sensor 'foo' for device 'battery'",
 "path": "instances[0].sensors.foo"}
```

| code | meaning | connection |
|---|---|---|
| `bad_json` | the frame is not JSON | stays open |
| `bad_message` | the JSON is not an object | stays open |
| `unknown_type` | unknown `type` | stays open |
| `bad_states` | `items` is missing, not a list, or too long | stays open |
| `invalid_config` | the whole `config` was rejected and the previous one stays in force. `path` points at the first problem | stays open |
| `rate_limited` | too many messages | closed with `4429` |

### `pong`

```json
{"type": "pong"}
```

Answer to `ping`.

## 4. Messages from the client

### `config`

Replaces everything the server knew about this site.

```json
{"type": "config", "currency": "EUR",
 "instances": [
   {"id": "battery-1", "device": "battery", "name": "Battery 1",
    "sensors": {
      "state_of_charge": {"source": "sensor.b1_soc"},
      "capacity": {"source": "static"},
      "reserve": {"source": "static"},
      "mode": {"source": "static"},
      "enabled": {"source": "static"}}}
 ]}
```

* **Instance.** `id` matches `^[a-z0-9][a-z0-9_-]{0,39}$`, is unique within the site and MUST stay
  stable: a new id is a new history. `device` is a device `id` from the catalogue. `name` is 1 to 80
  characters. A site may have any number of instances of one device type, up to
  `limits.max_instances` in total. Each instance has at least one sensor.
* **Sensor entry.** The key is a sensor `id` of that device. The value is
  `{"source": "<opaque string>"}`. For an entity selector, `source` identifies the entity (Home
  Assistant clients send its entity ID). For a number, select, or boolean selector, use
  `{"source": "static"}`: `static` is a reserved marker, not an entity ID. A static-only device
  is valid. The value itself is sent in `states`, never in `config`; legacy `fixed` entries are not
  part of this contract. The same entity source may fill several sensors. An omitted slot has no data.
* `currency`: an ISO code of up to 8 characters, used to format costs.
* **Effect.** Instances and sensors that were in the previous `config` but are missing from this
  one are **deleted together with their stored history**. The `ack` lists what was removed:
  `removed.instances` are the ids of instances that are gone, `removed.sensors` the keys of sensors
  that were taken out of instances that still exist (the sensors of a removed instance are not
  repeated there).

### Keys

Every registered sensor, including a static sensor, gets the key **`<instance id>.<sensor id>`**,
for example `battery-1.capacity`. The `states` message uses these keys.

### `states`

```json
{"type": "states", "items": [
  {"key": "battery-1.state_of_charge", "ts": 1795805160.2, "value": 62.5}]}
```

```json
{"type": "states", "items": [
  {"key": "battery-1.capacity", "ts": 1795805160.2, "value": 13500}]}
```

```json
{"type": "states", "items": [
  {"key": "battery-1.mode", "ts": 1795805160.2, "value": "auto"}]}
```

```json
{"type": "states", "items": [
  {"key": "battery-1.enabled", "ts": 1795805160.2, "value": false}]}
```

* Entity readings MUST be finite JSON **numbers** in the sensor's catalogue unit. Static values
  MUST be JSON numbers, strings, or booleans as appropriate to the selector: number, select, and
  boolean respectively. Zero and false are values, not missing data. The server MUST validate the
  value and advertised selector constraints (such as number range/step and select options).
* A client sends a static value on initial submission or actual change, not in periodic snapshots.
  Send each pending static value in its own single-item `states` message after the config ACK.
* `ts` is Unix seconds (a float is fine) and optional; the server clock is used when it is missing.
  Per key, timestamps MUST NOT go backwards. Retried updates need a valid current timestamp.

### `ping`

```json
{"type": "ping"}
```

## 5. How the server stores values

For entity readings, the server keeps one bucket per key per minute rather than raw readings.

* **Counter:** the sum of the increases. The first reading has no increase. A fall to below 90% of
  the previous value is a meter reset, and the new value is the increase. A smaller fall is noise:
  no increase, and the baseline follows the meter. A gap of more than 1 h between two readings is
  not counted, so an outage does not show up as one huge increase.
* **Gauge:** minimum, average, maximum and last value.

For static slots, the server persists the latest accepted typed value indefinitely without periodic
refresh. Repeated delivery of the same value after an uncertain ACK must be safe.

## 6. Client guidance

* **Throttle entity readings.** At most one reading per key every few seconds (5 s is a good
  default) and send only the latest value. Skip unchanged values, but send every entity key at least
  once per 60 s so that charts have no gaps. Static slots have no listeners or periodic snapshots.
* **Reconnect.** Exponential backoff from 1 s to 60 s with jitter. Always send `config` first after
  reconnecting and wait for its ACK before sending pending values.
* **Offline buffer.** Keep a bounded buffer for entity readings (for example the last 120 batches).
  Persist the latest pending static value per key across reloads and reconnects, preserving zero and
  false. Retry uncertain delivery, which can duplicate a value. Track all states ACKs in order and
  clear a pending static value only when its own single-item ACK confirms acceptance; do not clear a
  newer value when an older in-flight value is acknowledged. Surface rejected values rather than
  retrying them indefinitely.
* **Registration safety.** Replacement config deletes omitted history. Preserve unrelated mappings;
  do not send a partial config when a catalogue or saved mapping cannot be interpreted. Cache the
  last valid catalogue for offline configuration; if none is available, report it unavailable.
* **Never** send readings for a key that was not declared in `config`.

## 7. Versioning

This sandbox contract remains at `version: 2`; compatibility with earlier version 2 fixed-value
messages is not required. Server and client changes must be deployed together. The corresponding
server implementation and verification are separate work, not implied by these documents.

## 8. Checking a client or a server

The schemas and example conversations can be used when implementing or checking a client or server.
Schema validation alone cannot validate a value against the registered catalogue selector, or verify
ACK order and persistence; those require server behavior tests.
