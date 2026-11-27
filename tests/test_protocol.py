"""Focused checks for the protocol v2 message helpers."""

import asyncio
import json
from datetime import datetime, timezone
from unittest.mock import AsyncMock, Mock, patch

import pytest

from homeassistant.core import State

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


def test_device_changes_save_on_submit():
    from custom_components.ha_multiplayer_client.config_flow import (
        HAMultiplayerClientOptionsFlowHandler,
    )

    flow = object.__new__(HAMultiplayerClientOptionsFlowHandler)
    flow.async_create_entry = Mock(side_effect=lambda **kwargs: kwargs)
    flow._catalog = CATALOG
    flow._devices = []
    flow._device_type = "watermeter"
    flow._editing_id = None

    result = asyncio.run(flow.async_step_configure_device({"consumption": "sensor.main"}))
    assert result["data"]["devices"][0]["sensors"] == {"consumption": "sensor.main"}

    flow._editing_id = "watermeter_1"
    flow._device_type = "watermeter"
    result = asyncio.run(flow.async_step_configure_device({"name": "Main"}))
    assert result["data"]["devices"][0]["name"] == "Main"

    result = asyncio.run(flow.async_step_remove_device({"instance_id": "watermeter_1"}))
    assert result["data"]["devices"] == []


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
