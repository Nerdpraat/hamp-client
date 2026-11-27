"""The HA Multiplayer Client integration."""
from __future__ import annotations

import asyncio
import copy
import json
import logging
import random
from typing import Any

import websockets
from websockets import exceptions as ws_exceptions

from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    CONF_API_KEY,
    EVENT_HOMEASSISTANT_STOP,
)
from homeassistant.core import HomeAssistant, Event, State, callback
from homeassistant.helpers.event import async_track_state_change_event

from .api import (
    CannotConnect,
    InvalidAuth,
    UnsupportedVersion,
    build_config_message,
    build_state_item,
    connect_websocket,
    is_auth_error,
    parse_hello,
)
from .const import (
    DOMAIN,
    CONF_URL,
    CONF_DEVICES,
)

_LOGGER = logging.getLogger(__name__)


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Set up HA Multiplayer Client from a config entry."""
    _LOGGER.debug("Setting up entry %s for %s", entry.entry_id, DOMAIN)
    manager = HAMultiplayerClientManager(hass, entry)

    hass.data.setdefault(DOMAIN, {})[entry.entry_id] = manager

    entry.async_on_unload(entry.add_update_listener(update_listener))
    entry.async_on_unload(
        hass.bus.async_listen_once(EVENT_HOMEASSISTANT_STOP, manager.stop)
    )

    try:
        await manager.start()
    except Exception as e:
        _LOGGER.exception("Failed to start HA Multiplayer Client manager: %s", e)
        return False

    return True


async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Unload a config entry."""
    manager = hass.data[DOMAIN].pop(entry.entry_id)
    await manager.stop()
    return True


async def update_listener(hass: HomeAssistant, entry: ConfigEntry) -> None:
    """Handle options update."""
    manager = hass.data[DOMAIN][entry.entry_id]
    await manager.stop()
    hass.async_create_task(manager.start())


class HAMultiplayerClientManager:
    """Manages the protocol v2 WebSocket connection and readings."""

    def __init__(self, hass: HomeAssistant, config_entry: ConfigEntry):
        """Initialize the manager."""
        self.hass = hass
        self.config_entry = config_entry
        self._task: asyncio.Task | None = None
        self._websocket: Any = None
        self._stop = False

        self._out_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self._ready = asyncio.Event()
        self._hello_received = asyncio.Event()
        self._force_reconnect = asyncio.Event()
        self._refresh_lock = asyncio.Lock()

        self._catalog: list[dict[str, Any]] = []
        self._keys: dict[str, dict[str, Any]] = {}
        self._entity_keys: dict[str, list[str]] = {}
        self._last_config_resend = 0.0
        self._last_error: Exception | None = None

        self._state_unsub = None
        self._keepalive_task: asyncio.Task | None = None

    @property
    def _conf(self) -> dict[str, Any]:
        """Return the combined data and options."""
        return {**self.config_entry.data, **self.config_entry.options}

    async def start(self) -> None:
        """Start the manager's connection task."""
        self._stop = False
        self._task = self.hass.async_create_task(self._run())
        _LOGGER.info("HA Multiplayer Client manager started")

    async def stop(self, event: Event | None = None) -> None:
        """Stop the manager's connection task."""
        self._stop = True
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        await self._teardown_connection()
        _LOGGER.info("HA Multiplayer Client manager stopped.")

    async def async_refresh_catalog(self) -> list[dict[str, Any]]:
        """Reconnect once and return the fresh hello catalogue."""
        async with self._refresh_lock:
            if self._task is None or self._task.done():
                raise CannotConnect("Client is not running")

            self._hello_received.clear()
            self._force_reconnect.set()
            if self._websocket is not None:
                try:
                    await self._websocket.close()
                except Exception:  # noqa: BLE001 - closing a dead socket is best effort
                    pass

            try:
                await asyncio.wait_for(self._hello_received.wait(), timeout=15)
            except asyncio.TimeoutError as err:
                if isinstance(self._last_error, InvalidAuth):
                    raise InvalidAuth("Invalid API key") from err
                if isinstance(self._last_error, UnsupportedVersion):
                    raise UnsupportedVersion(str(self._last_error)) from err
                raise CannotConnect("Timed out refreshing the catalogue") from err

            return copy.deepcopy(self._catalog)

    async def _run(self) -> None:
        """Keep a protocol v2 connection alive."""
        url = self._conf[CONF_URL]
        api_key = self._conf[CONF_API_KEY]
        backoff = 1

        while not self._stop:
            delay = 1
            try:
                async with connect_websocket(url, api_key) as websocket:
                    self._websocket = websocket
                    hello = await self._read_hello(websocket)
                    self._apply_hello(hello)
                    self._last_error = None
                    self._hello_received.set()
                    await self._send_config(websocket)
                    backoff = 1
                    await self._serve(websocket)
            except asyncio.CancelledError:
                raise
            except Exception as err:  # noqa: BLE001 - classified below
                self._last_error = err
                if is_auth_error(err):
                    delay = 300
                    _LOGGER.error("Server rejected the API key; retrying in 5 minutes")
                elif isinstance(err, UnsupportedVersion):
                    delay = 300
                    _LOGGER.error("%s; retrying in 5 minutes", err)
                elif (
                    isinstance(err, ws_exceptions.ConnectionClosed)
                    and err.code == 4000
                ):
                    delay = 60
                    _LOGGER.warning(
                        "Another client replaced this connection; retrying in 60 seconds"
                    )
                else:
                    delay = backoff
                    backoff = min(60, backoff * 2)
                    _LOGGER.warning("Connection problem: %s; retrying in %s seconds", err, delay)
            finally:
                self._websocket = None
                await self._teardown_connection()

            if self._force_reconnect.is_set():
                self._force_reconnect.clear()
                continue

            await self._sleep(delay + random.uniform(0, 1))

    async def _sleep(self, delay: float) -> None:
        """Sleep, but wake immediately for an Options refresh."""
        try:
            await asyncio.wait_for(self._force_reconnect.wait(), timeout=delay)
            self._force_reconnect.clear()
        except asyncio.TimeoutError:
            pass

    async def _read_hello(self, websocket: Any) -> dict[str, Any]:
        """Read and validate the hello message."""
        raw = await asyncio.wait_for(websocket.recv(), 10)
        return parse_hello(raw, "Server did not send JSON")

    def _apply_hello(self, hello: dict[str, Any]) -> None:
        """Store hello data and rebuild the key map."""
        self._catalog = hello["devices"]
        self._build_keys()

    def _build_keys(self) -> None:
        """Map outgoing protocol keys to entity ids and catalogue units."""
        catalog_by_id = {device["id"]: device for device in self._catalog}
        keys: dict[str, dict[str, Any]] = {}
        for device in self._conf.get(CONF_DEVICES, []):
            definition = catalog_by_id.get(device.get("device_type"))
            if definition is None:
                continue
            sensor_defs = {
                sensor["id"]: sensor for sensor in definition.get("sensors", [])
            }
            for sensor_id, entity_id in device.get("sensors", {}).items():
                definition_sensor = sensor_defs.get(sensor_id)
                if not entity_id or definition_sensor is None:
                    continue
                key = f"{device['instance_id']}.{sensor_id}"
                keys[key] = {
                    "entity_id": entity_id,
                    "unit": definition_sensor.get("unit", ""),
                }

        self._keys = keys
        self._entity_keys = {}
        for key, sensor in keys.items():
            self._entity_keys.setdefault(sensor["entity_id"], []).append(key)

    def _config_payload(self) -> dict[str, Any]:
        """Build the current config message."""
        return build_config_message(self._conf.get(CONF_DEVICES, []), self._catalog)

    async def _send_config(self, websocket: Any) -> None:
        """Send config; states wait for the ack."""
        await websocket.send(json.dumps(self._config_payload()))

    async def _serve(self, websocket: Any) -> None:
        """Run the reader and writer until either side closes."""
        receive_task = asyncio.create_task(self._receive_loop(websocket))
        send_task = asyncio.create_task(self._send_loop(websocket))
        done, pending = await asyncio.wait(
            {receive_task, send_task}, return_when=asyncio.FIRST_COMPLETED
        )
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        for task in done:
            task.result()

    async def _receive_loop(self, websocket: Any) -> None:
        """Handle incoming protocol messages."""
        async for raw in websocket:
            try:
                message = json.loads(raw)
            except (TypeError, ValueError):
                continue
            if not isinstance(message, dict):
                continue

            message_type = message.get("type")
            if message_type == "ack":
                if message.get("for") == "config":
                    _LOGGER.info(
                        "Server accepted config: %s instances, %s sensors",
                        message.get("instances"),
                        message.get("sensors"),
                    )
                    self._ready.set()
                    self._install_state_listener()
                    self._queue_snapshot()
                elif message.get("for") == "states":
                    if message.get("rejected"):
                        _LOGGER.warning(
                            "Server rejected %s readings", message.get("rejected")
                        )
                    if message.get("unknown_keys"):
                        self._resend_config_once()
            elif message_type == "error":
                _LOGGER.error(
                    "Server error %s: %s (%s)",
                    message.get("code"),
                    message.get("message"),
                    message.get("path"),
                )
                if message.get("code") == "rate_limited":
                    await websocket.close()
            elif message_type == "ping":
                self._out_queue.put_nowait({"type": "pong"})

    async def _send_loop(self, websocket: Any) -> None:
        """Send queued messages in order."""
        while True:
            message = await self._out_queue.get()
            await websocket.send(json.dumps(message))

    def _resend_config_once(self) -> None:
        """Resend config after unknown keys, at most once per 30 seconds."""
        now = self.hass.loop.time()
        if now - self._last_config_resend < 30:
            return
        self._last_config_resend = now
        self._ready.clear()
        self._out_queue.put_nowait(self._config_payload())

    def _install_state_listener(self) -> None:
        """Subscribe to the configured entities."""
        self._remove_state_listener()
        if not self._keys:
            return
        self._state_unsub = async_track_state_change_event(
            self.hass, list(self._entity_keys), self._on_state_change
        )
        self._keepalive_task = asyncio.create_task(self._keepalive_loop())

    def _remove_state_listener(self) -> None:
        """Unsubscribe from state changes."""
        if self._state_unsub is not None:
            self._state_unsub()
            self._state_unsub = None

    @callback
    def _on_state_change(self, event: Event) -> None:
        """Send every changed sensor value immediately."""
        new_state: State | None = event.data.get("new_state")
        if new_state is None or not self._ready.is_set():
            return
        for key in self._entity_keys.get(new_state.entity_id, []):
            item = build_state_item(key, self._keys[key], new_state)
            if item is None:
                continue
            self._out_queue.put_nowait({"type": "states", "items": [item]})

    def _queue_snapshot(self) -> None:
        """Queue the current values for every configured key."""
        items: list[dict[str, Any]] = []
        for key, sensor in self._keys.items():
            state = self.hass.states.get(sensor["entity_id"])
            if state is None:
                continue
            item = build_state_item(key, sensor, state)
            if item is None:
                continue
            items.append(item)

        for offset in range(0, len(items), 1000):
            self._out_queue.put_nowait(
                {"type": "states", "items": items[offset : offset + 1000]}
            )

    async def _keepalive_loop(self) -> None:
        """Resend the latest values once per minute, per protocol guidance."""
        try:
            while not self._stop:
                await asyncio.sleep(60)
                if self._ready.is_set():
                    self._queue_snapshot()
        except asyncio.CancelledError:
            pass

    async def _teardown_connection(self) -> None:
        """Clean up per-connection state."""
        self._ready.clear()
        self._hello_received.clear()
        self._remove_state_listener()
        if self._keepalive_task is not None:
            self._keepalive_task.cancel()
            await asyncio.gather(self._keepalive_task, return_exceptions=True)
            self._keepalive_task = None
