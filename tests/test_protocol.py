"""Focused checks for the protocol v2 message helpers."""

import asyncio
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
                    "removed_sensor": "sensor.old",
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
