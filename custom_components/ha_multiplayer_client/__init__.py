"""The HA Multiplayer Client integration."""
from __future__ import annotations

import asyncio
import json
import logging
import ssl
from datetime import timedelta

import websockets

from homeassistant.config_entries import ConfigEntry
from homeassistant.const import (
    CONF_API_KEY,
    EVENT_HOMEASSISTANT_STOP,
)
from homeassistant.core import HomeAssistant, Event, State
from homeassistant.helpers.event import async_track_time_interval

from .api import async_publish_readings
from .const import (
    DOMAIN,
    CONF_URL,
    CONF_DEVICES,
    CONF_UPDATE_INTERVAL,
)

_LOGGER = logging.getLogger(__name__)


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Set up HA Multiplayer Client from a config entry."""
    _LOGGER.debug("Setting up entry %s for %s", entry.entry_id, DOMAIN)
    manager = HAMultiplayerClientManager(hass, entry)

    hass.data.setdefault(DOMAIN, {})[entry.entry_id] = manager

    entry.async_on_unload(entry.add_update_listener(update_listener))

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
    """Manages the WebSocket connection and data sending."""

    def __init__(self, hass: HomeAssistant, config_entry: ConfigEntry):
        """Initialize the manager."""
        self.hass = hass
        self.config_entry = config_entry
        self._ws_task: asyncio.Task | None = None
        self._update_task_remover: asyncio.TimerHandle | None = None
        self._data_queue = asyncio.Queue()

    @property
    def _conf(self):
        """Return the combined data and options."""
        return {**self.config_entry.data, **self.config_entry.options}

    async def start(self):
        """Start the manager's tasks."""
        self._ws_task = self.hass.async_create_task(self._websocket_client())
        
        update_interval = timedelta(seconds=self._conf.get(CONF_UPDATE_INTERVAL, 10))
        self._update_task_remover = async_track_time_interval(
            self.hass, self._collect_and_queue_data, update_interval
        )
        
        self.config_entry.async_on_unload(
            self.hass.bus.async_listen_once(EVENT_HOMEASSISTANT_STOP, self.stop)
        )

    async def stop(self, event: Event | None = None):
        """Stop the manager's tasks."""
        if self._update_task_remover:
            self._update_task_remover()
            self._update_task_remover = None
        if self._ws_task and not self._ws_task.done():
            self._ws_task.cancel()
            await self._ws_task
        _LOGGER.info("HA Multiplayer Client manager stopped.")

    async def _collect_and_queue_data(self, now=None):
        """Collect data from entities and put it in the queue."""
        entities = list(
            dict.fromkeys(
                eid
                for device in self._conf.get(CONF_DEVICES, [])
                for eid in device.get("sensors", {}).values()
                if eid
            )
        )
        readings = []
        for entity_id in entities:
            state: State | None = self.hass.states.get(entity_id)
            if state and state.state not in ("unknown", "unavailable"):
                try:
                    value = float(state.state)
                    readings.append(
                        {
                            "entityId": entity_id,
                            "value": value,
                            "unit": state.attributes.get("unit_of_measurement", "W"),
                            "ts": int(state.last_updated.timestamp()),
                        }
                    )
                except (ValueError, TypeError):
                    _LOGGER.warning(
                        "Could not convert state of %s to a float: %s",
                        entity_id,
                        state.state,
                    )
        if readings:
            await self._data_queue.put(readings)

    async def _websocket_client(self):
        """The main WebSocket client loop."""
        url = self._conf[CONF_URL]
        api_key = self._conf[CONF_API_KEY]

        if '?' in url:
            uri = f"{url}&api_key={api_key}"
        else:
            uri = f"{url}?api_key={api_key}"

        # Pre-create the SSL context in an executor to avoid blocking the
        # event loop with load_default_certs() / set_default_verify_paths().
        ssl_context = await self.hass.async_add_executor_job(ssl.create_default_context)

        while not self.hass.is_stopping:
            try:
                async with websockets.connect(uri, ssl=ssl_context) as websocket:
                    _LOGGER.info("Connected to HA Multiplayer Client server")
                    try:
                        async with asyncio.timeout(10):
                            message = await websocket.recv()
                            msg_data = json.loads(message)
                            if msg_data.get("type") != "ready":
                                _LOGGER.error("Server not ready, received: %s. Retrying in 60s.", message)
                                await asyncio.sleep(60)
                                continue
                            _LOGGER.info("Server is ready: %s", msg_data)
                    except (asyncio.TimeoutError, json.JSONDecodeError):
                        _LOGGER.error("Did not receive ready message from server. Retrying in 60s.")
                        await asyncio.sleep(60)
                        continue

                    while not self.hass.is_stopping:
                        readings_batch = await self._data_queue.get()
                        payload = {
                            "type": "readings",
                            "readings": readings_batch,
                        }
                        await async_publish_readings(self.hass, payload)
                        _LOGGER.debug("Sent %d readings", len(readings_batch))

            except websockets.exceptions.ConnectionClosedError:
                _LOGGER.warning("Connection to server closed. Reconnecting in 10 seconds...")
            except (websockets.exceptions.InvalidURI, OSError) as e:
                _LOGGER.error("Failed to connect to server: %s. Will not retry.", e)
                return # Permanent error
            except Exception as e:
                _LOGGER.error("An unexpected error occurred in WebSocket client: %s", e)
            
            if not self.hass.is_stopping:
                await asyncio.sleep(10)
