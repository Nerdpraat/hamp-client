"""Checks for native device subentries and multi-server setup."""
import asyncio
from types import MappingProxyType, SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest

from homeassistant.config_entries import ConfigEntries, ConfigEntry, ConfigEntryItems, ConfigSubentry
from homeassistant.core import HomeAssistant
from homeassistant.data_entry_flow import AbortFlow

from custom_components.ha_multiplayer_client import HAMultiplayerClientManager
from custom_components.ha_multiplayer_client.api import CannotConnect
from custom_components.ha_multiplayer_client.config_flow import (
    DeviceSubentryFlow,
    HAMultiplayerClientConfigFlow,
)
from custom_components.ha_multiplayer_client.const import DOMAIN


DATA_DEVICE = {
    "instance_id": "meter_1",
    "device_type": "meter",
    "name": "Original",
    "sensors": {"power": "sensor.original"},
}
OPTION_DEVICE = {
    "instance_id": "meter_7",
    "device_type": "meter",
    "name": "Main",
    "sensors": {"power": "sensor.main", "removed": "sensor.old"},
}


def config_entry(data_devices, options, version=1):
    return ConfigEntry(
        domain=DOMAIN,
        title="Hub",
        data={"url": "ws://example", "api_key": "secret", "devices": data_devices},
        options=options,
        source="user",
        version=version,
        minor_version=1,
        unique_id=DOMAIN,
        discovery_keys=MappingProxyType({}),
        subentries_data=None,
    )


def test_connection_task_does_not_block_startup(tmp_path):
    async def run():
        hass = HomeAssistant(str(tmp_path))
        manager = HAMultiplayerClientManager(hass, config_entry([], {}, version=2))
        started = asyncio.Event()

        async def connect():
            started.set()
            await asyncio.Event().wait()

        manager._run = connect
        await manager.start()
        try:
            await asyncio.wait_for(started.wait(), timeout=1)
            await asyncio.wait_for(hass.async_block_till_done(), timeout=1)
            assert not manager._task.done()
        finally:
            await manager.stop()
        assert manager._task.cancelled()

    asyncio.run(run())


def config_entries(entry):
    entries = object.__new__(ConfigEntries)
    entries.hass = SimpleNamespace(verify_event_loop_thread=Mock())
    entries._entries = ConfigEntryItems(entries.hass)
    entries._entries[entry.entry_id] = entry
    entries._async_save_and_notify = Mock()
    return entries


@pytest.mark.parametrize(
    ("data_devices", "options", "expected"),
    [
        ([DATA_DEVICE], {"other": 42}, [DATA_DEVICE]),
        ([DATA_DEVICE], {"other": 42, "devices": [OPTION_DEVICE]}, [OPTION_DEVICE]),
        ([DATA_DEVICE], {"other": 42, "devices": []}, []),
    ],
)
def test_migrate_effective_devices_to_native_subentries(data_devices, options, expected):
    from custom_components.ha_multiplayer_client import async_migrate_entry

    entry = config_entry(data_devices, options)
    entries = config_entries(entry)
    hass = SimpleNamespace(config_entries=entries)

    assert asyncio.run(async_migrate_entry(hass, entry)) is True
    assert entry.version == 2
    assert entry.options.get("other") == 42
    assert entry.data["url"] == "ws://example"
    assert entry.data["api_key"] == "secret"
    subentries = list(entry.subentries.values())
    assert len(subentries) == len(expected)
    for subentry, record in zip(subentries, expected):
        assert isinstance(subentry, ConfigSubentry)
        assert subentry.subentry_type == "device"
        assert subentry.unique_id == record["instance_id"]
        assert subentry.title == record["name"]
        assert dict(subentry.data) == record
    assert "devices" not in entry.data
    assert "devices" not in entry.options
    assert HAMultiplayerClientManager(hass, entry)._conf["devices"] == expected


def test_migration_can_resume_after_partial_failure():
    from custom_components.ha_multiplayer_client import async_migrate_entry

    entry = config_entry([DATA_DEVICE, OPTION_DEVICE], {"other": 42})
    entries = config_entries(entry)
    hass = SimpleNamespace(config_entries=entries)
    add_subentry = entries.async_add_subentry
    attempts = 0

    def add_with_failure(entry, subentry):
        nonlocal attempts
        attempts += 1
        return add_subentry(entry, subentry) if attempts == 1 else False

    with patch.object(entries, "async_add_subentry", side_effect=add_with_failure):
        assert asyncio.run(async_migrate_entry(hass, entry)) is False
    assert entry.version == 1
    assert entry.data["devices"] == [DATA_DEVICE, OPTION_DEVICE]
    assert len(entry.subentries) == 1
    assert asyncio.run(async_migrate_entry(hass, entry)) is True
    assert entry.version == 2
    assert [dict(subentry.data) for subentry in entry.subentries.values()] == [DATA_DEVICE, OPTION_DEVICE]


def test_migration_rejects_duplicate_instance_ids_without_losing_records():
    from custom_components.ha_multiplayer_client import async_migrate_entry

    duplicate = {**DATA_DEVICE, "name": "Another"}
    entry = config_entry([DATA_DEVICE, duplicate], {"other": 42})
    entries = config_entries(entry)
    assert asyncio.run(async_migrate_entry(SimpleNamespace(config_entries=entries), entry)) is False
    assert entry.version == 1
    assert entry.data["devices"] == [DATA_DEVICE, duplicate]


def test_runtime_uses_current_subentries_not_legacy_data():
    entry = config_entry([DATA_DEVICE], {"devices": [DATA_DEVICE], "other": 42}, version=2)
    entries = config_entries(entry)
    hass = SimpleNamespace(config_entries=entries)
    subentry = ConfigSubentry(
        subentry_type="device", unique_id=OPTION_DEVICE["instance_id"],
        title=OPTION_DEVICE["name"], data=MappingProxyType(OPTION_DEVICE),
    )
    entries.async_add_subentry(entry, subentry)
    manager = HAMultiplayerClientManager(hass, entry)
    assert manager._conf["devices"] == [OPTION_DEVICE]
    assert manager._conf["other"] == 42
    manager._catalog = [{"id": "meter", "sensors": [{"id": "power", "unit": "W"}]}]
    manager._build_keys()
    assert manager._keys == {"meter_7.power": {"entity_id": "sensor.main", "unit": "W"}}
    with pytest.raises(CannotConnect, match="Configured sensor removed is missing from the catalogue"):
        manager._config_payload()
    entries.async_update_subentry(entry, subentry, data={**OPTION_DEVICE, "name": "Edited"}, title="Edited")
    assert manager._conf["devices"] == [{**OPTION_DEVICE, "name": "Edited"}]
    with patch("homeassistant.config_entries.dr.async_get"), patch("homeassistant.config_entries.er.async_get"):
        entries.async_remove_subentry(entry, subentry.subentry_id)
    assert manager._conf["devices"] == []


def device_flow(entry, entries, manager, source="user", subentry_id=None):
    flow = DeviceSubentryFlow()
    flow.flow_id = "flow"
    flow.handler = (entry.entry_id, "device")
    flow.context = {"source": source}
    if subentry_id is not None:
        flow.context["subentry_id"] = subentry_id
    flow.hass = SimpleNamespace(data={DOMAIN: {entry.entry_id: manager}}, config_entries=entries)
    return flow


def test_native_device_creation_and_reconfiguration():
    async def run():
        entry = config_entry([], {}, version=2)
        entries = config_entries(entry)
        manager = SimpleNamespace(
            _websocket=object(), _hello_received=SimpleNamespace(is_set=lambda: True),
            _catalog=[{"id": "meter", "name": "Meter", "sensors": [
                {"id": "power", "name": "Power", "selector": {"domain": "sensor"}},
            ]}],
        )
        flow = device_flow(entry, entries, manager)
        assert (await flow.async_step_user())["type"] == "form"
        form = await flow.async_step_user({"device_type": "meter"})
        assert form["type"] == "form"
        assert form["step_id"] == "device"
        invalid = await flow.async_step_device({"name": " ", "sensor_power": "sensor.main"})
        assert invalid["errors"]["base"] == "invalid_name"
        invalid = await flow.async_step_device({"name": "Main", "sensor_power": "not an entity"})
        assert invalid["errors"]["base"] == "invalid_entity"
        result = await flow.async_step_device({"name": "Main", "sensor_power": "sensor.main"})
        assert result["type"] == "create_entry"
        assert result["unique_id"] == result["data"]["instance_id"]
        assert result["data"] == {
            "instance_id": result["unique_id"], "device_type": "meter", "name": "Main",
            "sensors": {"power": "sensor.main"},
        }
        record = {**result["data"], "sensors": {"power": "sensor.main", "removed": "sensor.old"}}
        subentry = ConfigSubentry(
            subentry_type="device", unique_id=result["unique_id"],
            title=result["title"], data=MappingProxyType(record),
        )
        entries.async_add_subentry(entry, subentry)
        edit = device_flow(entry, entries, manager, source="reconfigure", subentry_id=subentry.subentry_id)
        assert (await edit.async_step_reconfigure())["type"] == "form"
        result = await edit.async_step_reconfigure({"name": "Edited", "sensor_power": "sensor.new"})
        assert result["reason"] == "reconfigure_successful"
        assert subentry.unique_id == record["instance_id"]
        assert subentry.title == "Edited"
        assert subentry.data["sensors"] == {"power": "sensor.new", "removed": "sensor.old"}
    asyncio.run(run())


def test_native_device_flow_unavailable_catalog():
    async def run():
        entry = config_entry([], {}, version=2)
        entries = config_entries(entry)
        manager = SimpleNamespace(_websocket=None, _hello_received=SimpleNamespace(is_set=lambda: False), _catalog=[])
        flow = device_flow(entry, entries, manager)
        assert (await flow.async_step_user())["reason"] == "catalog_unavailable"
        manager._websocket = object()
        manager._hello_received = SimpleNamespace(is_set=lambda: True)
        assert (await flow.async_step_user())["reason"] == "catalog_empty"
    asyncio.run(run())


def test_native_selectors_and_offline_catalog():
    async def run():
        entry = config_entry([], {}, version=2)
        entries = config_entries(entry)
        manager = SimpleNamespace(
            _websocket=None, _hello_received=SimpleNamespace(is_set=lambda: False),
            _catalog=[{"id": "meter", "sensors": [
                {"id": "power", "selector": {"entity": {"domain": "sensor"}}},
                {"id": "capacity", "selector": {"number": {"min": 0, "max": 10}}},
                {"id": "enabled", "selector": {"boolean": {}}},
                {"id": "mode", "selector": {"select": {"options": ["sensor.option", "other"]}}},
            ]}],
        )
        flow = device_flow(entry, entries, manager)
        form = await flow.async_step_user({"device_type": "meter"})
        assert form["type"] == "form"
        fields = {str(key): value for key, value in form["data_schema"].schema.items()}
        assert [fields[f"sensor_{key}"].selector_type for key in ("power", "capacity", "enabled", "mode")] == [
            "entity", "number", "boolean", "select"
        ]
        values = {"name": "Meter", "sensor_power": "sensor.main", "sensor_capacity": 0,
                  "sensor_enabled": False, "sensor_mode": "sensor.option"}
        for key, invalid in (("sensor_power", "switch.wrong"), ("sensor_capacity", 11),
                             ("sensor_capacity", float("nan")), ("sensor_enabled", "false"),
                             ("sensor_mode", "missing")):
            result = await flow.async_step_device({**values, key: invalid})
            assert result["type"] == "form"
            assert result["errors"]["base"] in ("invalid_entity", "invalid_value")
        result = await flow.async_step_device(values)
        assert result["data"]["sensors"] == {
            "power": "sensor.main", "capacity": {"fixed": 0},
            "enabled": {"fixed": False}, "mode": {"fixed": "sensor.option"},
        }
        subentry = ConfigSubentry(subentry_type="device", unique_id=result["unique_id"],
                                  title=result["title"], data=MappingProxyType(result["data"]))
        entries.async_add_subentry(entry, subentry)
        edit = device_flow(entry, entries, manager, source="reconfigure", subentry_id=subentry.subentry_id)
        form = await edit.async_step_reconfigure()
        markers = {str(key): key for key in form["data_schema"].schema}
        assert markers["sensor_capacity"].description["suggested_value"] == 0
        assert markers["sensor_enabled"].description["suggested_value"] is False
        assert markers["sensor_mode"].description["suggested_value"] == "sensor.option"
        assert markers["sensor_power"].description["suggested_value"] == "sensor.main"
        assert (await edit.async_step_reconfigure(values))["reason"] == "reconfigure_successful"
        assert subentry.data["sensors"] == result["data"]["sensors"]
        manager._catalog[0]["sensors"][0]["selector"] = {"number": {"min": "invalid"}}
        assert (await edit.async_step_reconfigure())["reason"] == "invalid_selector"
    asyncio.run(run())


def test_device_flows_use_their_hub_catalog():
    async def run():
        first = config_entry([], {}, version=2)
        second = config_entry([], {}, version=2)
        entries = config_entries(first)
        entries._entries[second.entry_id] = second
        def manager(device):
            return SimpleNamespace(_websocket=object(), _hello_received=SimpleNamespace(is_set=lambda: True),
                                   _catalog=[{"id": device, "name": device, "sensors": []}])
        first_manager, second_manager = manager("first"), manager("second")
        for entry, own, other in ((first, first_manager, second_manager), (second, second_manager, first_manager)):
            flow = device_flow(entry, entries, own)
            flow.hass.data[DOMAIN][second.entry_id if entry is first else first.entry_id] = other
            assert flow._catalog() == own._catalog
            assert (await flow.async_step_user())["type"] == "form"
            assert (await flow.async_step_user({"device_type": own._catalog[0]["id"]}))["type"] == "form"
            assert (await flow.async_step_device({"name": "Device"}))["type"] == "create_entry"
    asyncio.run(run())


def test_legacy_url_guard_before_probe():
    flow = object.__new__(HAMultiplayerClientConfigFlow)
    flow._async_current_entries = Mock(return_value=[config_entry([], {}, version=2)])
    flow.async_abort = Mock(side_effect=lambda **kwargs: kwargs)
    flow.async_set_unique_id = AsyncMock()
    flow._abort_if_unique_id_configured = Mock()
    with patch("custom_components.ha_multiplayer_client.config_flow.async_probe_server", new_callable=AsyncMock) as probe:
        result = asyncio.run(flow.async_step_user({"url": " ws://example/ ", "api_key": "secret"}))
    assert result["reason"] == "already_configured"
    flow.async_set_unique_id.assert_awaited_once_with("ws://example/ws/ingest")
    probe.assert_not_awaited()


def test_flow_checks_legacy_entries_after_probe():
    flow = object.__new__(HAMultiplayerClientConfigFlow)
    flow._async_current_entries = Mock(side_effect=[[], [config_entry([], {}, version=2)]])
    flow.async_set_unique_id = AsyncMock()
    flow._abort_if_unique_id_configured = Mock()
    flow.async_abort = Mock(side_effect=lambda **kwargs: kwargs)
    flow.async_create_entry = Mock()
    with patch("custom_components.ha_multiplayer_client.config_flow.async_probe_server", new_callable=AsyncMock) as probe:
        probe.return_value = {"site": {"name": "Hub"}}
        result = asyncio.run(flow.async_step_user({"url": "ws://example", "api_key": "secret"}))
    assert result["reason"] == "already_configured"
    flow.async_create_entry.assert_not_called()


def test_overlapping_flows_only_one_probe():
    async def run():
        entered = asyncio.Event()
        release = asyncio.Event()
        flows = []
        config = SimpleNamespace(
            flow=SimpleNamespace(async_progress_by_handler=lambda *args, **kwargs: [
                {"flow_id": flow.flow_id, "context": flow.context}
                for flow in flows
                if all(flow.context.get(k) == v for k, v in kwargs.get("match_context", {}).items())
            ]),
            async_entry_for_domain_unique_id=lambda *args: None,
        )
        for number in range(2):
            flow = HAMultiplayerClientConfigFlow()
            flow.flow_id = str(number)
            flow.handler = DOMAIN
            flow.context = {"source": "user"}
            flow.hass = SimpleNamespace(config_entries=config)
            flow._async_current_entries = Mock(return_value=[])
            flow.async_create_entry = Mock(return_value={"type": "create_entry"})
            flows.append(flow)

        async def probe(*args):
            entered.set()
            await release.wait()
            return {"site": {"name": "Hub"}}

        with patch("custom_components.ha_multiplayer_client.config_flow.async_probe_server", side_effect=probe) as mocked:
            task = asyncio.create_task(flows[0].async_step_user({"url": "ws://example", "api_key": "key"}))
            await entered.wait()
            with pytest.raises(AbortFlow, match="already_in_progress"):
                await flows[1].async_step_user({"url": "ws://example/", "api_key": "key"})
            other = asyncio.create_task(flows[1].async_step_user({"url": "ws://other", "api_key": "key"}))
            await asyncio.sleep(0)
            assert mocked.await_count == 2
            release.set()
            assert (await task)["type"] == "create_entry"
            assert (await other)["type"] == "create_entry"
    asyncio.run(run())
