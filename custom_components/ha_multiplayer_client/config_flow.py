"""Config flow for HA Multiplayer Client."""
from __future__ import annotations

import logging
from typing import Any

import voluptuous as vol

from homeassistant.config_entries import (
    ConfigEntry,
    ConfigFlow,
    ConfigFlowResult,
    OptionsFlowWithConfigEntry,
)
import homeassistant.helpers.selector as selector

from .api import CannotConnect, InvalidAuth, async_fetch_devices
from .const import (
    DOMAIN,
    CONF_URL,
    CONF_API_KEY,
    CONF_DEVICES,
    CONF_UPDATE_INTERVAL,
    DEFAULT_URL,
    DEFAULT_API_KEY,
    DEFAULT_UPDATE_INTERVAL,
)

_LOGGER = logging.getLogger(__name__)

DEFAULT_TITLE = "HA Multiplayer Client"


def _optional(key: str, value: Any) -> vol.Optional:
    """Optional key pre-filled with the current value, if any."""
    if value:
        return vol.Optional(key, description={"suggested_value": value})
    return vol.Optional(key)


class DeviceManagementMixin:
    """Shared device management steps for the config and options flows."""

    _catalog: list[dict[str, Any]]
    _devices: list[dict[str, Any]]
    _update_interval: int
    _device_type: str | None
    _editing_id: str | None

    def _catalog_entry(self, device_type: str) -> dict[str, Any] | None:
        return next((d for d in self._catalog if d["id"] == device_type), None)

    def _device_record(self, instance_id: str) -> dict[str, Any] | None:
        return next((d for d in self._devices if d["instance_id"] == instance_id), None)

    def _new_instance_id(self, device_type: str) -> str:
        used = {d["instance_id"] for d in self._devices}
        n = 1
        while f"{device_type}_{n}" in used:
            n += 1
        return f"{device_type}_{n}"

    def _instance_schema(self, known_only: bool) -> vol.Schema:
        options = [
            selector.SelectOptionDict(value=d["instance_id"], label=d["name"])
            for d in self._devices
            if not known_only or self._catalog_entry(d["device_type"])
        ]
        return vol.Schema(
            {
                vol.Required("instance_id"): selector.SelectSelector(
                    selector.SelectSelectorConfig(
                        options=options, mode=selector.SelectSelectorMode.DROPDOWN
                    )
                )
            }
        )

    async def async_step_device_menu(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        """Show the device management menu."""
        options = ["add_device"]
        if any(self._catalog_entry(d["device_type"]) for d in self._devices):
            options.append("edit_device")
        if self._devices:
            options.append("remove_device")
        options.append("finish")
        return self.async_show_menu(step_id="device_menu", menu_options=options)

    async def async_step_add_device(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        """Pick a device type to add."""
        if user_input is not None:
            self._device_type = user_input["device_type"]
            self._editing_id = None
            return await self.async_step_configure_device()

        options = [selector.SelectOptionDict(value=d["id"], label=d["name"]) for d in self._catalog]
        return self.async_show_form(
            step_id="add_device",
            data_schema=vol.Schema(
                {
                    vol.Required("device_type"): selector.SelectSelector(
                        selector.SelectSelectorConfig(
                            options=options, mode=selector.SelectSelectorMode.DROPDOWN
                        )
                    )
                }
            ),
        )

    async def async_step_edit_device(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        """Pick a device instance to edit."""
        if user_input is not None:
            record = self._device_record(user_input["instance_id"])
            if record is None:
                return await self.async_step_device_menu()
            self._editing_id = record["instance_id"]
            self._device_type = record["device_type"]
            return await self.async_step_configure_device()

        return self.async_show_form(
            step_id="edit_device", data_schema=self._instance_schema(known_only=True)
        )

    async def async_step_remove_device(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        """Pick a device instance to remove."""
        if user_input is not None:
            self._devices = [d for d in self._devices if d["instance_id"] != user_input["instance_id"]]
            return await self.async_step_device_menu()

        return self.async_show_form(
            step_id="remove_device", data_schema=self._instance_schema(known_only=False)
        )

    async def async_step_configure_device(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        """Configure the name and sensors of a device instance."""
        record = self._device_record(self._editing_id) if self._editing_id else None
        catalog = self._catalog_entry(self._device_type or "")
        if catalog is None:
            return await self.async_step_device_menu()

        instance_id = record["instance_id"] if record else self._new_instance_id(catalog["id"])
        default_name = f"{catalog['name']} #{instance_id.rsplit('_', 1)[1]}"

        if user_input is not None:
            record_data = {
                "instance_id": instance_id,
                "device_type": catalog["id"],
                "name": (user_input.get("name") or "").strip() or default_name,
                "sensors": {
                    s["id"]: user_input[s["id"]] for s in catalog["sensors"] if user_input.get(s["id"])
                },
            }
            if record:
                self._devices = [
                    record_data if d["instance_id"] == instance_id else d for d in self._devices
                ]
            else:
                self._devices.append(record_data)
            self._editing_id = None
            self._device_type = None
            return await self.async_step_device_menu()

        existing = record["sensors"] if record else {}
        schema: dict[Any, Any] = {
            _optional("name", record["name"] if record else None): str,
        }
        for sensor in catalog["sensors"]:
            schema[_optional(sensor["id"], existing.get(sensor["id"]))] = selector.EntitySelector(
                selector.EntitySelectorConfig(**sensor["selector"])
            )

        sensors_info = "\n".join(
            f"- **{s['name']}** (`{s['id']}`): {s['description']}" for s in catalog["sensors"]
        )
        return self.async_show_form(
            step_id="configure_device",
            data_schema=vol.Schema(schema),
            description_placeholders={
                "device_name": catalog["name"],
                "device_description": catalog["description"],
                "sensors_info": sensors_info,
            },
        )

    async def async_step_finish(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        """Set the update interval and save."""
        if user_input is not None:
            return await self._async_save(user_input[CONF_UPDATE_INTERVAL])

        return self.async_show_form(
            step_id="finish",
            data_schema=vol.Schema(
                {vol.Required(CONF_UPDATE_INTERVAL, default=self._update_interval): int}
            ),
        )

    async def _async_save(self, update_interval: int) -> ConfigFlowResult:
        """Persist the devices and update interval."""
        raise NotImplementedError


class HAMultiplayerClientConfigFlow(DeviceManagementMixin, ConfigFlow, domain=DOMAIN):
    """HA Multiplayer Client config flow."""

    VERSION = 1

    _url: str
    _api_key: str

    async def async_step_user(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        """Handle a flow initiated by the user."""
        errors: dict[str, str] = {}
        if user_input is not None:
            try:
                self._catalog = await async_fetch_devices(
                    self.hass, user_input[CONF_URL], user_input[CONF_API_KEY]
                )
            except InvalidAuth:
                errors["base"] = "invalid_auth"
            except CannotConnect:
                errors["base"] = "cannot_connect"
            except Exception:
                _LOGGER.exception("Unexpected error fetching devices")
                errors["base"] = "unknown"
            else:
                self._url = user_input[CONF_URL]
                self._api_key = user_input[CONF_API_KEY]
                self._devices = []
                self._update_interval = DEFAULT_UPDATE_INTERVAL
                return await self.async_step_device_menu()

        return self.async_show_form(
            step_id="user",
            data_schema=vol.Schema(
                {
                    vol.Required(CONF_URL, default=DEFAULT_URL): str,
                    vol.Required(CONF_API_KEY, default=DEFAULT_API_KEY): str,
                }
            ),
            errors=errors,
        )

    async def _async_save(self, update_interval: int) -> ConfigFlowResult:
        """Create the config entry."""
        return self.async_create_entry(
            title=DEFAULT_TITLE,
            data={
                CONF_URL: self._url,
                CONF_API_KEY: self._api_key,
                CONF_DEVICES: self._devices,
                CONF_UPDATE_INTERVAL: update_interval,
            },
        )

    @staticmethod
    def async_get_options_flow(config_entry: ConfigEntry) -> OptionsFlowWithConfigEntry:
        """Get the options flow for this handler."""
        return HAMultiplayerClientOptionsFlowHandler(config_entry)


class HAMultiplayerClientOptionsFlowHandler(DeviceManagementMixin, OptionsFlowWithConfigEntry):
    """Handles options flow for the component."""

    async def async_step_init(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        """Fetch the latest catalog and open the device menu."""
        try:
            self._catalog = await async_fetch_devices(
                self.hass, self.config_entry.data[CONF_URL], self.config_entry.data[CONF_API_KEY]
            )
        except InvalidAuth:
            return self.async_abort(reason="invalid_auth")
        except CannotConnect:
            return self.async_abort(reason="cannot_connect")

        data = {**self.config_entry.data, **self.config_entry.options}
        self._devices = list(data.get(CONF_DEVICES, []))
        self._update_interval = data.get(CONF_UPDATE_INTERVAL, DEFAULT_UPDATE_INTERVAL)
        return await self.async_step_device_menu()

    async def _async_save(self, update_interval: int) -> ConfigFlowResult:
        """Store the devices and update interval as options."""
        return self.async_create_entry(
            title="",
            data={CONF_DEVICES: self._devices, CONF_UPDATE_INTERVAL: update_interval},
        )
