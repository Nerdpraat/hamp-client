"""WebSocket protocol helpers for HA Multiplayer Client (protocol v2)."""
from __future__ import annotations

import asyncio
import inspect
import json
import logging
import math
import re
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import websockets
from websockets import exceptions as ws_exceptions

from homeassistant.core import State
from homeassistant.exceptions import HomeAssistantError
from homeassistant.util import unit_conversion
from homeassistant.util.ssl import get_default_context

from .const import INGEST_PATH, PROTOCOL_VERSION

_LOGGER = logging.getLogger(__name__)

_INSTANCE_ID = re.compile(r"^[a-z0-9][a-z0-9_-]{0,39}$")

_CONVERTERS = (
    unit_conversion.PowerConverter,
    unit_conversion.EnergyConverter,
    unit_conversion.VolumeConverter,
    unit_conversion.VolumeFlowRateConverter,
    unit_conversion.TemperatureConverter,
    unit_conversion.PressureConverter,
    unit_conversion.MassConverter,
    unit_conversion.DistanceConverter,
    unit_conversion.SpeedConverter,
    unit_conversion.DataRateConverter,
    unit_conversion.UnitlessRatioConverter,
)

_INVALID_STATUS = getattr(ws_exceptions, "InvalidStatus", None) or getattr(
    ws_exceptions, "InvalidStatusCode", None
)
_AUTH_EXCEPTIONS = tuple(exc for exc in (_INVALID_STATUS,) if exc)


class CannotConnect(HomeAssistantError):
    """Server could not be reached."""


class InvalidAuth(HomeAssistantError):
    """Server rejected the API key."""


class UnsupportedVersion(HomeAssistantError):
    """Server speaks a protocol version this client does not support."""


def normalize_url(url: str) -> str:
    """Return a valid ingest WebSocket URL."""
    url = url.strip()
    parsed = urlsplit(url)
    if parsed.scheme not in ("ws", "wss") or not parsed.netloc:
        raise CannotConnect("Server URL must start with ws:// or wss:// and include a host")
    path = parsed.path
    if path in ("", "/"):
        path = INGEST_PATH
    return urlunsplit((parsed.scheme, parsed.netloc, path, parsed.query, ""))


def connect_websocket(uri: str, api_key: str):
    """Create a websocket connection with the bearer token, across websockets versions."""
    headers = {"Authorization": f"Bearer {api_key}"}
    ssl_options = {"ssl": get_default_context()} if urlsplit(uri).scheme == "wss" else {}
    try:
        params = inspect.signature(websockets.connect).parameters
    except (TypeError, ValueError):
        params = {}
    if "extra_headers" in params and "additional_headers" not in params:
        return websockets.connect(uri, extra_headers=headers, open_timeout=10, **ssl_options)
    return websockets.connect(uri, additional_headers=headers, open_timeout=10, **ssl_options)


def _status_code(err: Exception) -> int | None:
    response = getattr(err, "response", None)
    return getattr(response, "status_code", getattr(err, "status_code", None))


def is_auth_error(err: Exception) -> bool:
    """Return True when a handshake failed because the key was rejected."""
    return isinstance(err, _AUTH_EXCEPTIONS) and _status_code(err) in (401, 403)


async def async_probe_server(url: str, api_key: str) -> dict[str, Any]:
    """Connect, read the hello catalogue, and disconnect."""
    uri = normalize_url(url)
    api_key = api_key.strip()
    if not api_key:
        raise InvalidAuth("API key is empty")
    try:
        async with connect_websocket(uri, api_key) as websocket:
            raw = await asyncio.wait_for(websocket.recv(), 10)
    except _AUTH_EXCEPTIONS as err:
        if _status_code(err) in (401, 403):
            raise InvalidAuth("Invalid API key") from err
        raise CannotConnect("Server rejected the WebSocket handshake") from err
    except (OSError, asyncio.TimeoutError, ws_exceptions.InvalidHandshake,
            ws_exceptions.InvalidURI) as err:
        raise CannotConnect("Could not connect to the server") from err

    return parse_hello(raw)


def parse_hello(raw: Any, json_error: str = "Server did not send a JSON hello") -> dict[str, Any]:
    try:
        hello = json.loads(raw)
    except (TypeError, ValueError) as err:
        raise CannotConnect(json_error) from err

    if not isinstance(hello, dict) or hello.get("type") != "hello":
        raise CannotConnect("Server did not start with a hello message")
    if hello.get("version") != PROTOCOL_VERSION:
        raise UnsupportedVersion(f"Unsupported protocol version: {hello.get('version')}")
    if not isinstance(hello.get("devices"), list):
        raise CannotConnect("Server hello has no device catalogue")
    return hello


def build_config_message(
    devices: list[dict[str, Any]], catalog: list[dict[str, Any]]
) -> dict[str, Any]:
    """Build a v2 config message, skipping invalid or empty instances."""
    catalog_by_id = {device["id"]: device for device in catalog}
    instances: list[dict[str, Any]] = []

    for device in devices:
        instance_id = device.get("instance_id", "")
        device_type = device.get("device_type", "")
        definition = catalog_by_id.get(device_type)
        if definition is None or not _INSTANCE_ID.match(instance_id):
            raise CannotConnect(f"Unknown device type or invalid instance id: {instance_id}")

        known_sensors = {sensor["id"]: sensor for sensor in definition.get("sensors", [])}
        sensors = {}
        for sensor_id, value in device.get("sensors", {}).items():
            if value is None or value == "":
                continue
            if sensor_id not in known_sensors:
                raise CannotConnect(f"Configured sensor {sensor_id} is missing from the catalogue")
            selector = known_sensors[sensor_id].get("selector", {})
            if isinstance(value, dict) and set(value) == {"fixed"}:
                fixed = value["fixed"]
                valid = (
                    "number" in selector and type(fixed) in (int, float) and math.isfinite(fixed)
                    or "select" in selector and isinstance(fixed, str)
                    or "boolean" in selector and isinstance(fixed, bool)
                )
                if not valid:
                    raise CannotConnect(f"Invalid static value for sensor {sensor_id}")
                sensors[sensor_id] = {"source": "static"}
            elif isinstance(value, str) and (not selector or "entity" in selector):
                sensors[sensor_id] = {"source": value}
            else:
                raise CannotConnect(f"Invalid mapping for sensor {sensor_id}")
        if not sensors:
            continue

        instances.append(
            {
                "id": instance_id,
                "device": device_type,
                "name": str(device.get("name") or definition.get("name") or instance_id)[:80],
                "sensors": sensors,
            }
        )

    return {"type": "config", "instances": instances}


def convert_value(value: float, from_unit: str | None, to_unit: str | None) -> float | None:
    """Convert a value to the unit the server expects."""
    if not to_unit or from_unit == to_unit:
        return value
    if not from_unit:
        return None

    for converter in _CONVERTERS:
        if from_unit in converter.VALID_UNITS and to_unit in converter.VALID_UNITS:
            try:
                return converter.convert(value, from_unit, to_unit)
            except HomeAssistantError:
                return None
    return None


def build_state_item(
    key: str, sensor: dict[str, Any], state: State
) -> dict[str, Any] | None:
    """Build one states item from a Home Assistant state."""
    if state.state in ("unknown", "unavailable"):
        return None
    try:
        value = float(state.state)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(value):
        return None

    converted = convert_value(
        value,
        state.attributes.get("unit_of_measurement"),
        sensor.get("unit", ""),
    )
    if converted is None:
        _LOGGER.debug(
            "Skipping %s: cannot convert %s to %s",
            key,
            state.attributes.get("unit_of_measurement"),
            sensor.get("unit"),
        )
        return None
    return {"key": key, "ts": state.last_updated.timestamp(), "value": converted}
