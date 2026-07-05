"""Config flow for HA Multiplayer Client."""
from __future__ import annotations

import asyncio
import logging
import ssl
from typing import Any

import voluptuous as vol
import websockets

from homeassistant.config_entries import (
    ConfigEntry,
    ConfigFlow,
    OptionsFlowWithConfigEntry,
)
from homeassistant.const import CONF_API_KEY
from homeassistant.core import HomeAssistant
from homeassistant.data_entry_flow import FlowResult
import homeassistant.helpers.selector as selector

from .const import (
    DOMAIN,
    CONF_URL,
    CONF_SITE_ID,
    CONF_ENTITIES,
    CONF_UPDATE_INTERVAL,
    DEFAULT_URL,
    DEFAULT_API_KEY,
    DEFAULT_SITE_ID,
    DEFAULT_UPDATE_INTERVAL,
)

_LOGGER = logging.getLogger(__name__)


async def _get_energy_dashboard_sensors(hass: HomeAssistant) -> list[str]:
    """Read sensor entity IDs configured in the HA Energy Dashboard."""
    sensors: list[str] = []

    # Try the public energy API first (latest HA).
    try:
        from homeassistant.components.energy import async_get_manager

        manager = await async_get_manager(hass)
        if manager:
            data = getattr(manager, "data", None) or getattr(manager, "prefs", None)
            sensors = _extract_sensors_from_energy_data(data)
            if sensors:
                _LOGGER.debug(
                    "Found %d sensor(s) via energy API: %s", len(sensors), sensors
                )
                return sensors
    except Exception as e:
        _LOGGER.debug("Energy API not available, will try storage: %s", e)

    # Fallback: read energy preferences directly from HA storage.
    try:
        from homeassistant.helpers.storage import Store

        store = Store(hass, 1, "energy")
        data = await store.async_load()
        sensors = _extract_sensors_from_energy_data(data)
        if sensors:
            _LOGGER.debug(
                "Found %d sensor(s) via storage: %s", len(sensors), sensors
            )
    except Exception as e:
        _LOGGER.error("Failed to read energy dashboard preferences: %s", e)

    return sensors


def _extract_sensors_from_energy_data(data) -> list[str]:
    """Extract sensor entity IDs from energy dashboard data."""
    sensors: list[str] = []
    if not data:
        return sensors

    # Handle dataclass objects.
    if hasattr(data, "energy_sources"):
        sources = data.energy_sources
        devices = getattr(data, "device_consumption", [])
    elif isinstance(data, dict):
        sources = data.get("energy_sources", [])
        devices = data.get("device_consumption", [])
    else:
        return sensors

    for source in sources:
        if hasattr(source, "type"):
            source_type = source.type
            flow_from = getattr(source, "flow_from", [])
            flow_to = getattr(source, "flow_to", [])
            stat_from = getattr(source, "stat_energy_from", None)
            stat_to = getattr(source, "stat_energy_to", None)
        elif isinstance(source, dict):
            source_type = source.get("type")
            flow_from = source.get("flow_from", [])
            flow_to = source.get("flow_to", [])
            stat_from = source.get("stat_energy_from")
            stat_to = source.get("stat_energy_to")
        else:
            continue

        if source_type == "grid":
            for flow in flow_from:
                _append_energy_stat(flow, sensors, "stat_energy_from")
                _append_energy_stat(flow, sensors, "entity_energy_price")
            for flow in flow_to:
                _append_energy_stat(flow, sensors, "stat_energy_to")
        elif source_type in ("solar", "gas", "water"):
            if stat_from:
                sensors.append(stat_from)
        elif source_type == "battery":
            if stat_from:
                sensors.append(stat_from)
            if stat_to:
                sensors.append(stat_to)

    for device in devices:
        _append_energy_stat(device, sensors, "stat_consumption")

    return [s for s in dict.fromkeys(sensors) if s]


def _append_energy_stat(item, sensors: list[str], key: str) -> None:
    """Helper to extract a sensor entity ID from an energy flow/device item."""
    if hasattr(item, key):
        value = getattr(item, key)
    elif isinstance(item, dict):
        value = item.get(key)
    else:
        return
    if value:
        sensors.append(value)


class HAMultiplayerClientConfigFlow(ConfigFlow, domain=DOMAIN):
    """HA Multiplayer Client config flow."""

    VERSION = 1
    user_input: dict[str, Any] = {}

    async def async_step_user(self, user_input: dict[str, Any] | None = None) -> FlowResult:
        """Handle a flow initiated by the user."""
        _LOGGER.debug("Starting config flow user step, input=%s", user_input)
        errors: dict[str, str] = {}
        if user_input is not None:
            url = user_input[CONF_URL]
            api_key = user_input[CONF_API_KEY]

            try:
                if '?' in url:
                    uri = f"{url}&api_key={api_key}"
                else:
                    uri = f"{url}?api_key={api_key}"

                _LOGGER.debug("Validating connection to %s", uri)
                ssl_context = await self.hass.async_add_executor_job(ssl.create_default_context)
                async with asyncio.timeout(10):
                    async with websockets.connect(uri, ssl=ssl_context) as websocket:
                        response = await websocket.recv()
                        _LOGGER.debug("Server response: %s", response)
                        if "ready" not in response:
                            errors["base"] = "invalid_auth"
            except (websockets.exceptions.InvalidURI, websockets.exceptions.WebSocketException, TimeoutError) as e:
                _LOGGER.warning("Could not connect to server during config flow: %s", e)
                errors["base"] = "cannot_connect"
            except Exception as e:
                _LOGGER.exception("Unexpected error during config flow validation: %s", e)
                errors["base"] = "unknown"

            if not errors:
                self.user_input = user_input
                return await self.async_step_entities()

        return self.async_show_form(
            step_id="user",
            data_schema=vol.Schema(
                {
                    vol.Required(CONF_URL, default=DEFAULT_URL): str,
                    vol.Required(CONF_API_KEY, default=DEFAULT_API_KEY): str,
                    vol.Required(CONF_SITE_ID, default=DEFAULT_SITE_ID): str,
                }
            ),
            errors=errors,
        )

    async def async_step_entities(self, user_input: dict[str, Any] | None = None) -> FlowResult:
        """Handle entity selection."""
        _LOGGER.debug("Starting config flow entities step, input=%s", user_input)
        if user_input is not None:
            self.user_input.update(user_input)
            _LOGGER.debug("Creating config entry with data: %s", self.user_input)
            return self.async_create_entry(
                title=self.user_input[CONF_SITE_ID], data=self.user_input
            )

        energy_sensors = await _get_energy_dashboard_sensors(self.hass)
        _LOGGER.debug("Pre-populating %d energy dashboard sensors", len(energy_sensors))

        return self.async_show_form(
            step_id="entities",
            data_schema=vol.Schema(
                {
                    vol.Required(CONF_ENTITIES, default=energy_sensors): selector.EntitySelector(
                        selector.EntitySelectorConfig(
                            domain="sensor", multiple=True
                        ),
                    ),
                    vol.Required(CONF_UPDATE_INTERVAL, default=DEFAULT_UPDATE_INTERVAL): int,
                }
            ),
        )

    @staticmethod
    def async_get_options_flow(config_entry: ConfigEntry) -> OptionsFlowWithConfigEntry:
        """Get the options flow for this handler."""
        return HAMultiplayerClientOptionsFlowHandler(config_entry)


class HAMultiplayerClientOptionsFlowHandler(OptionsFlowWithConfigEntry):
    """Handles options flow for the component."""

    async def async_step_init(self, user_input: dict[str, Any] | None = None) -> FlowResult:
        """Manage the options."""
        _LOGGER.debug("Starting options flow init step, input=%s", user_input)
        if user_input is not None:
            return self.async_create_entry(title="", data=user_input)

        energy_sensors = await _get_energy_dashboard_sensors(self.hass)
        existing_entities = self.config_entry.options.get(CONF_ENTITIES, self.config_entry.data.get(CONF_ENTITIES, []))
        all_sensors = list(dict.fromkeys(existing_entities + energy_sensors))

        _LOGGER.debug("Pre-populating %d sensors in options flow", len(all_sensors))

        schema = vol.Schema(
            {
                vol.Required(
                    CONF_ENTITIES,
                    default=all_sensors,
                ): selector.EntitySelector(
                    selector.EntitySelectorConfig(domain="sensor", multiple=True),
                ),
                vol.Required(
                    CONF_UPDATE_INTERVAL,
                    default=self.config_entry.options.get(CONF_UPDATE_INTERVAL, self.config_entry.data.get(CONF_UPDATE_INTERVAL, DEFAULT_UPDATE_INTERVAL)),
                ): int,
            }
        )
        return self.async_show_form(step_id="init", data_schema=schema)

