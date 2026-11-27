"""Focused checks for the protocol v2 message helpers."""

import asyncio
import copy
import json
import ssl
from datetime import datetime, timezone
from unittest.mock import AsyncMock, Mock, patch

import pytest

from homeassistant.core import State
from homeassistant.util.ssl import get_default_context

from custom_components.ha_multiplayer_client import HAMultiplayerClientManager
from custom_components.ha_multiplayer_client.api import (
    CannotConnect,
    UnsupportedVersion,
    async_probe_server,
    build_config_message,
    build_state_item,
    convert_value,
    normalize_url,
)

CATALOG = [
    {
        "id": "watermeter",
        "name": "Water Meter",
        "sensors": [
            {"id": "consumption", "name": "Consumption", "unit": "m3"},
            {"id": "flow", "name": "Flow", "unit": "m3/h"},
        ],
    }
]


def test_normalize_url():
    assert normalize_url("wss://hub.example") == "wss://hub.example/ws/ingest"
    assert normalize_url("ws://hub.example/ws/ingest") == "ws://hub.example/ws/ingest"


@pytest.mark.parametrize("scheme", ("ws", "wss"))
@pytest.mark.parametrize("legacy_headers", (False, True))
def test_probe_and_manager_use_websocket_tls_context(scheme, legacy_headers):
    url = f"{scheme}://hub.example/ws/ingest"
    hello = {"type": "hello", "version": 2, "devices": []}
    websocket = AsyncMock()
    websocket.recv.return_value = json.dumps(hello)
    connection = AsyncMock()
    connection.__aenter__.return_value = websocket
    calls = []

    def modern_connect(uri, *, additional_headers, **kwargs):
        calls.append((uri, {"additional_headers": additional_headers, **kwargs}))
        return connection

    def legacy_connect(uri, *, extra_headers, **kwargs):
        calls.append((uri, {"extra_headers": extra_headers, **kwargs}))
        return connection

    async def run():
        assert await async_probe_server(url, " key ") == hello
        entry = Mock(data={"url": url, "api_key": "key"}, options={}, subentries={})
        manager = HAMultiplayerClientManager(Mock(), entry)
        manager._serve = AsyncMock(side_effect=lambda _: setattr(manager, "_stop", True))
        manager._sleep = AsyncMock(side_effect=lambda _: setattr(manager, "_stop", True))
        await manager._run()
        manager._serve.assert_awaited_once_with(websocket)

    connect = legacy_connect if legacy_headers else modern_connect
    with patch("custom_components.ha_multiplayer_client.api.websockets.connect", new=connect):
        with patch("ssl.create_default_context", side_effect=AssertionError("Loaded certificates")):
            asyncio.run(run())

    header = "extra_headers" if legacy_headers else "additional_headers"
    expected = {header: {"Authorization": "Bearer key"}, "open_timeout": 10}
    if scheme == "wss":
        context = get_default_context()
        assert context.check_hostname
        assert context.verify_mode == ssl.CERT_REQUIRED
        expected["ssl"] = context
    assert calls == [(url, expected), (url, expected)]


def test_tls_probe_does_not_load_certificates_in_event_loop():
    async def run():
        accepted = asyncio.Event()

        async def close_connection(reader, writer):
            accepted.set()
            writer.close()
            await writer.wait_closed()

        server = await asyncio.start_server(close_connection, "127.0.0.1", 0)
        async with server:
            port = server.sockets[0].getsockname()[1]
            with patch("urllib.request.proxy_bypass", return_value=True):
                with patch("ssl.create_default_context", side_effect=AssertionError("Loaded certificates")):
                    with pytest.raises(CannotConnect):
                        await async_probe_server(f"wss://127.0.0.1:{port}", "key")
            assert accepted.is_set()

    asyncio.run(run())


def test_build_config_skips_empty_and_unknown_sensors():
    message = build_config_message(
        [
            {
                "instance_id": "watermeter_1",
                "device_type": "watermeter",
                "name": "Main",
                "sensors": {
                    "consumption": "sensor.main",
                    "flow": "",
                },
            },
            {
                "instance_id": "watermeter_2",
                "device_type": "watermeter",
                "name": "Empty",
                "sensors": {},
            },
        ],
        CATALOG,
    )
    assert message == {
        "type": "config",
        "instances": [
            {
                "id": "watermeter_1",
                "device": "watermeter",
                "name": "Main",
                "sensors": {"consumption": {"source": "sensor.main"}},
            }
        ],
    }


def test_static_registration_and_delivery():
    async def run():
        entry = Mock(data={}, options={}, subentries={})
        manager = HAMultiplayerClientManager(Mock(), entry)
        manager._catalog = [{"id": "battery", "sensors": [
            {"id": "capacity", "selector": {"number": {}}},
            {"id": "enabled", "selector": {"boolean": {}}},
        ]}]
        device = {"instance_id": "battery_1", "device_type": "battery", "name": "Battery",
                  "sensors": {"capacity": {"fixed": 0}, "enabled": {"fixed": False}}}
        entry.subentries = {"one": Mock(subentry_type="device", data=device)}
        assert manager._config_payload()["instances"][0]["sensors"] == {
            "capacity": {"source": "static"}, "enabled": {"source": "static"}}
        manager._build_keys()
        assert manager._keys == {}
        await manager._sync_static()
        assert manager._saved["pending"] == {"battery_1.capacity": 0, "battery_1.enabled": False}
        manager._queue_static()
        first = manager._out_queue.get_nowait()["items"][0]
        second = manager._out_queue.get_nowait()["items"][0]
        manager._sent_states.extend([None, (first["key"], first["value"]), (second["key"], second["value"])])
        await manager._ack_states({"accepted": 1, "rejected": 0})
        assert len(manager._saved["pending"]) == 2
        await manager._ack_states({"accepted": 1, "rejected": 0})
        assert first["key"] not in manager._saved["pending"]
        await manager._ack_states({"accepted": 0, "rejected": 1})
        assert second["key"] in manager._saved["rejected"]
        await manager._sync_static()
        manager._queue_static()
        assert manager._out_queue.empty()
        device["sensors"]["enabled"] = {"fixed": True}
        await manager._sync_static()
        manager._queue_static()
        assert manager._out_queue.get_nowait()["items"][0]["value"] is True

    asyncio.run(run())


def test_static_retry_and_newer_value():
    async def run():
        entry = Mock(data={}, options={}, subentries={})
        device = {"instance_id": "one", "device_type": "battery", "sensors": {"mode": {"fixed": "auto"}}}
        entry.subentries = {"one": Mock(subentry_type="device", data=device)}
        manager = HAMultiplayerClientManager(Mock(), entry)
        await manager._sync_static()
        manager._queue_static()
        first = manager._out_queue.get_nowait()["items"][0]
        manager._sent_states.append((first["key"], first["value"]))
        device["sensors"]["mode"] = {"fixed": "manual"}
        await manager._sync_static()
        await manager._ack_states({"accepted": 1, "rejected": 0})
        assert manager._saved["pending"] == {"one.mode": "manual"}
        await manager._teardown_connection()
        manager._queue_static()
        assert manager._out_queue.get_nowait()["items"][0]["value"] == "manual"

    asyncio.run(run())


def test_static_pending_is_persisted_and_retried_after_restart():
    async def run():
        entry = Mock(data={}, options={}, subentries={})
        device = {"instance_id": "one", "device_type": "battery", "sensors": {"capacity": {"fixed": 0}}}
        entry.subentries = {"one": Mock(subentry_type="device", data=device)}
        saved = []
        store = Mock(async_save=AsyncMock(side_effect=lambda data: saved.append(copy.deepcopy(data))))
        manager = HAMultiplayerClientManager(Mock(), entry)
        manager._store = store
        await manager._sync_static()
        manager._queue_static()
        websocket = AsyncMock()
        send = asyncio.create_task(manager._send_loop(websocket))
        await asyncio.sleep(0)
        assert manager._sent_states[0] == ("one.capacity", 0)
        send.cancel()
        await asyncio.gather(send, return_exceptions=True)
        restarted = HAMultiplayerClientManager(Mock(), entry)
        restarted._saved = saved[-1]
        restarted._store = store
        await restarted._sync_static()
        restarted._queue_static()
        assert restarted._out_queue.get_nowait()["items"][0]["value"] == 0
        restarted._sent_states.append(("one.capacity", 0))
        await restarted._ack_states({"accepted": 1, "rejected": 0})
        assert saved[-1]["pending"] == {}
        await restarted._sync_static()
        restarted._queue_static()
        assert restarted._out_queue.empty()

    asyncio.run(run())


def test_config_rejects_missing_catalogue_sensor():
    device = {"instance_id": "watermeter_1", "device_type": "watermeter", "sensors": {"missing": "sensor.old"}}
    with pytest.raises(CannotConnect, match="missing from the catalogue"):
        build_config_message([device], CATALOG)


def test_convert_value():
    assert convert_value(1.5, "kW", "W") == 1500
    assert convert_value(1000, "Wh", "kWh") == 1
    assert convert_value(5, "m3", "m3") == 5
    assert convert_value(5, "furlongs", "m") is None


def test_build_state_item():
    state = State(
        "sensor.main",
        "1.5",
        {"unit_of_measurement": "kW"},
        last_updated=datetime(2026, 1, 1, tzinfo=timezone.utc),
    )
    item = build_state_item(
        "watermeter_1.consumption",
        {"unit": "W"},
        state,
    )
    assert item is not None
    assert item["key"] == "watermeter_1.consumption"
    assert item["value"] == 1500
    assert isinstance(item["ts"], float)

    unknown = State("sensor.main", "unknown", {}, last_updated=state.last_updated)
    assert build_state_item("watermeter_1.consumption", {"unit": "W"}, unknown) is None


def test_config_ack_initializes_an_unchanged_zero_reading():
    async def receive_ack():
        yield '{"type":"ack","for":"config"}'

    async def run():
        state = State(
            "sensor.solar", "0", {"unit_of_measurement": "W"},
            last_updated=datetime(2026, 1, 1, tzinfo=timezone.utc),
        )
        hass = Mock()
        hass.states.get.return_value = state
        manager = HAMultiplayerClientManager(hass, Mock())
        manager._keys = {"solar_1.power": {"entity_id": "sensor.solar", "unit": "W"}}
        manager._install_state_listener = Mock()
        now = state.last_updated.timestamp() + 86400
        with patch("custom_components.ha_multiplayer_client.time.time", return_value=now):
            await manager._receive_loop(receive_ack())
        assert manager._out_queue.get_nowait() == {
            "type": "states", "items": [{"key": "solar_1.power", "ts": now, "value": 0}],
        }

    asyncio.run(run())


@pytest.mark.parametrize(
    ("raw", "error", "message"),
    [
        ("not json", CannotConnect, "Server did not send"),
        (json.dumps({"type": "other"}), CannotConnect, "Server did not start"),
        (json.dumps({"type": "hello", "version": 1}), UnsupportedVersion, "Unsupported protocol"),
        (json.dumps({"type": "hello", "version": 2}), CannotConnect, "no device catalogue"),
    ],
)
def test_hello_validation_on_both_paths(raw, error, message):
    websocket = AsyncMock()
    websocket.recv.return_value = raw
    connection = AsyncMock()
    connection.__aenter__.return_value = websocket
    manager = object.__new__(HAMultiplayerClientManager)
    with patch("custom_components.ha_multiplayer_client.api.connect_websocket", return_value=connection):
        with pytest.raises(error, match=message) as probe_error:
            asyncio.run(async_probe_server("ws://hub.example", "key"))
    with pytest.raises(error, match=message) as manager_error:
        asyncio.run(manager._read_hello(websocket))
    if raw == "not json":
        assert str(probe_error.value) == "Server did not send a JSON hello"
        assert str(manager_error.value) == "Server did not send JSON"


def test_valid_hello_on_both_paths():
    hello = {"type": "hello", "version": 2, "devices": [], "site": {"name": "Test"}}
    websocket = AsyncMock()
    websocket.recv.return_value = json.dumps(hello)
    connection = AsyncMock()
    connection.__aenter__.return_value = websocket
    manager = object.__new__(HAMultiplayerClientManager)
    with patch("custom_components.ha_multiplayer_client.api.connect_websocket", return_value=connection):
        assert asyncio.run(async_probe_server("ws://hub.example", "key")) == hello
    assert asyncio.run(manager._read_hello(websocket)) == hello
