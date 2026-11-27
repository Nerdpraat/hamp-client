"""Config flow for HA Multiplayer Client."""
from __future__ import annotations

import logging
from typing import Any
from uuid import uuid4

import voluptuous as vol

from homeassistant.config_entries import ConfigEntry, ConfigFlow, ConfigSubentryFlow
from homeassistant.core import valid_entity_id
from homeassistant.data_entry_flow import FlowResult
from homeassistant.helpers.selector import EntitySelector, SelectSelector, SelectSelectorConfig, SelectOptionDict

from .api import CannotConnect, InvalidAuth, UnsupportedVersion, async_probe_server, normalize_url
from .const import CONF_API_KEY, CONF_URL, DEFAULT_TITLE, DOMAIN

_LOGGER = logging.getLogger(__name__)
_REQUIRED_TEXT = vol.All(str, vol.Length(min=1))


class HAMultiplayerClientConfigFlow(ConfigFlow, domain=DOMAIN):
    """HA Multiplayer Client config flow."""

    VERSION = 2

    async def async_step_user(self, user_input: dict[str, Any] | None = None) -> FlowResult:
        """Handle a flow initiated by the user."""
        errors: dict[str, str] = {}
        if user_input is not None:
            try:
                url = normalize_url(user_input[CONF_URL])
            except (CannotConnect, ValueError):
                errors["base"] = "cannot_connect"
            else:
                await self.async_set_unique_id(url)
                self._abort_if_unique_id_configured()
                if self._url_configured(url):
                    return self.async_abort(reason="already_configured")
                api_key = user_input[CONF_API_KEY].strip()
                try:
                    hello = await async_probe_server(url, api_key)
                except InvalidAuth:
                    errors["base"] = "invalid_auth"
                except UnsupportedVersion:
                    errors["base"] = "unsupported_version"
                except CannotConnect:
                    errors["base"] = "cannot_connect"
                except Exception:
                    _LOGGER.exception("Unexpected error validating the server")
                    errors["base"] = "unknown"
                else:
                    self._abort_if_unique_id_configured()
                    if self._url_configured(url):
                        return self.async_abort(reason="already_configured")
                    return self.async_create_entry(
                        title=hello.get("site", {}).get("name") or DEFAULT_TITLE,
                        data={CONF_URL: url, CONF_API_KEY: api_key},
                    )

        return self.async_show_form(
            step_id="user",
            data_schema=vol.Schema(
                {
                    vol.Required(CONF_URL): _REQUIRED_TEXT,
                    vol.Required(CONF_API_KEY): _REQUIRED_TEXT,
                }
            ),
            errors=errors,
        )

    def _url_configured(self, url: str) -> bool:
        for entry in self._async_current_entries():
            try:
                if normalize_url(entry.data[CONF_URL]) == url:
                    return True
            except (CannotConnect, ValueError, KeyError, TypeError):
                continue
        return False

    @classmethod
    def async_get_supported_subentry_types(cls, config_entry: ConfigEntry) -> dict[str, type[ConfigSubentryFlow]]:
        return {"device": DeviceSubentryFlow}


class DeviceSubentryFlow(ConfigSubentryFlow):
    def _catalog(self) -> list[dict[str, Any]] | None:
        manager = self.hass.data.get(DOMAIN, {}).get(self.handler[0])
        if not manager or manager._websocket is None or not manager._hello_received.is_set():
            return None
        return manager._catalog

    async def async_step_user(self, user_input: dict[str, Any] | None = None) -> FlowResult:
        catalog = self._catalog()
        if catalog is None:
            return self.async_abort(reason="catalog_unavailable")
        if not catalog:
            return self.async_abort(reason="catalog_empty")
        if user_input is not None:
            self._device_type = user_input["device_type"]
            return await self.async_step_device()
        return self.async_show_form(
            step_id="user",
            data_schema=vol.Schema({vol.Required("device_type"): SelectSelector(SelectSelectorConfig(
                options=[SelectOptionDict(value=device["id"], label=device.get("name", device["id"])) for device in catalog]
            ))}),
        )

    async def async_step_reconfigure(self, user_input: dict[str, Any] | None = None) -> FlowResult:
        self._device_type = self._get_reconfigure_subentry().data["device_type"]
        return await self._device_form("reconfigure", user_input)

    async def async_step_device(self, user_input: dict[str, Any] | None = None) -> FlowResult:
        return await self._device_form("device", user_input)

    async def _device_form(self, step_id: str, user_input: dict[str, Any] | None) -> FlowResult:
        catalog = self._catalog()
        if catalog is None:
            return self.async_abort(reason="catalog_unavailable")
        definition = next((device for device in catalog if device["id"] == self._device_type), None)
        if definition is None:
            return self.async_abort(reason="device_type_unavailable")
        existing = self._get_reconfigure_subentry() if step_id == "reconfigure" else None
        previous = dict(existing.data.get("sensors", {})) if existing else {}
        sensors = definition.get("sensors", [])
        sensor_ids = {sensor["id"] for sensor in sensors}
        errors = {}
        if user_input is not None:
            name = user_input["name"].strip()
            if not name or len(name) > 80:
                errors["base"] = "invalid_name"
            elif any(
                value and (not isinstance(value, str) or not valid_entity_id(value))
                for key, value in user_input.items() if key.startswith("sensor_")
            ):
                errors["base"] = "invalid_entity"
            else:
                mappings = {key: value for key, value in previous.items() if key not in sensor_ids}
                mappings.update({sensor["id"]: user_input[f"sensor_{sensor['id']}"] for sensor in sensors if user_input.get(f"sensor_{sensor['id']}")})
                if existing:
                    return self.async_update_and_abort(
                        self._get_entry(), existing, title=name,
                        data={**existing.data, "name": name, "sensors": mappings},
                    )
                instance_id = uuid4().hex
                return self.async_create_entry(
                    title=name, unique_id=instance_id,
                    data={"instance_id": instance_id, "device_type": self._device_type, "name": name, "sensors": mappings},
                )
        schema = {vol.Required("name", default=existing.data["name"] if existing else definition.get("name", self._device_type)): str}
        for sensor in sensors:
            key = f"sensor_{sensor['id']}"
            marker = vol.Optional(key, description={"suggested_value": previous[sensor["id"]]} if sensor["id"] in previous else {})
            schema[marker] = EntitySelector({**sensor.get("selector", {}), "multiple": False})
        return self.async_show_form(
            step_id=step_id,
            data_schema=vol.Schema(schema),
            errors=errors,
            description_placeholders={
                "device_name": definition.get("name", self._device_type),
                "sensor_list": "\n".join(
                    f"- `sensor_{sensor['id']}`: {sensor.get('name', sensor['id'])}"
                    for sensor in sensors
                ),
            },
        )
