"""Server API for HA Multiplayer Client. Mocked until the real endpoints exist."""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import yaml

from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError

_LOGGER = logging.getLogger(__name__)


class CannotConnect(HomeAssistantError):
    """Server could not be reached."""


class InvalidAuth(HomeAssistantError):
    """Server rejected the API key."""


async def async_fetch_devices(
    hass: HomeAssistant, url: str, api_key: str
) -> list[dict[str, Any]]:
    """Fetch the device catalog from the server."""
    # ponytail: mock fetch, swap body for aiohttp GET via async_get_clientsession(hass)
    def _read() -> str:
        return Path(__file__).with_name("devices.yaml").read_text(encoding="utf-8")

    text = await hass.async_add_executor_job(_read)
    return yaml.safe_load(text)["devices"]


async def async_publish_readings(hass: HomeAssistant, payload: dict[str, Any]) -> None:
    """Publish a batch of readings to the server."""
    # ponytail: mock publish, replace with websocket send
    _LOGGER.debug("Mock publish of %d readings", len(payload.get("readings", [])))
