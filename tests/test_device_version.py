# GPLv3; attribution terms: see NOTICE.md.

"""Daemon version in native Service info, with scoped retired-sensor cleanup."""

import grpc
import pytest
from homeassistant import config_entries
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.entity import EntityCategory

from custom_components.nordvpn import coordinator as coordinator_module


async def setup_service(hass, daemon):
    result = await hass.config_entries.flow.async_init(
        "nordvpn",
        context={"source": config_entries.SOURCE_USER},
        data={"socket_path": daemon.socket_path},
    )
    await hass.async_block_till_done()
    entry = result["result"]
    devices = dr.async_get(hass)
    device = devices.async_get_device_by_identifier(("nordvpn", entry.entry_id), entry.entry_id)
    assert device is not None
    return entry, device.id


@pytest.mark.parametrize("delay", [0, 0.05])
async def test_service_info_version_without_version_sensor(hass, daemon, wait_until, delay):
    daemon.version_delay = delay
    entry, device_id = await setup_service(hass, daemon)
    devices = dr.async_get(hass)
    await wait_until(lambda: devices.async_get(device_id).sw_version == "6.2.0")
    device = devices.async_get(device_id)
    assert device.entry_type == dr.DeviceEntryType.SERVICE
    assert device.model == "NordVPN Linux daemon"
    assert device.manufacturer == "Nord Security"
    entities = er.async_entries_for_config_entry(er.async_get(hass), entry.entry_id)
    assert len(entities) == 36
    assert not any(e.unique_id == f"{entry.entry_id}_version" for e in entities)
    assert hass.states.get("sensor.nordvpn_version") is None
    assert await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    await wait_until(lambda: devices.async_get(device_id).sw_version == "6.2.0")
    assert devices.async_get_device_by_identifier(("nordvpn", entry.entry_id), entry.entry_id).id == device_id
    assert len(devices.devices) == 1
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_service_version_updates_and_keeps_last_read_on_failure(hass, daemon, wait_until, monkeypatch):
    monkeypatch.setattr(coordinator_module, "_RECONNECT_INITIAL_DELAY", 0.02)
    daemon.version_code = 3015
    entry, device_id = await setup_service(hass, daemon)
    devices = dr.async_get(hass)
    await wait_until(lambda: devices.async_get(device_id).sw_version == "6.2.0")
    update_sensor = "binary_sensor.nordvpn_daemon_update_available"
    registry_entry = er.async_get(hass).async_get(update_sensor)
    assert registry_entry.unique_id == f"{entry.entry_id}_daemon_update_available"
    assert registry_entry.entity_category == EntityCategory.DIAGNOSTIC
    assert hass.states.get(update_sensor).attributes["device_class"] == "update"
    assert hass.states.get(update_sensor).state == "on"

    daemon.version_patch = 1
    daemon.version_code = 1000
    daemon.push_version()
    await wait_until(lambda: devices.async_get(device_id).sw_version == "6.2.1")
    assert hass.states.get(update_sensor).state == "off"
    daemon.version_error = grpc.StatusCode.UNAVAILABLE
    daemon.push_version()
    await wait_until(lambda: entry.runtime_data.data.version is None)
    assert hass.states.get(update_sensor).state == "unavailable"
    assert devices.async_get(device_id).sw_version == "6.2.1"
    assert entry.runtime_data.subscription_available
    assert hass.states.get("sensor.nordvpn_account").state == "logged_in"
    daemon.subscription_error = grpc.StatusCode.UNAVAILABLE
    daemon.publish(grpc.StatusCode.UNAVAILABLE)
    await wait_until(lambda: not entry.runtime_data.subscription_available)
    assert devices.async_get(device_id).sw_version == "6.2.1"
    daemon.version_error = None
    daemon.version_patch = 2
    daemon.version_code = 3015
    daemon.subscription_error = None
    await wait_until(lambda: devices.async_get(device_id).sw_version == "6.2.2")
    assert hass.states.get(update_sensor).state == "on"
    assert devices.async_get(device_id).model == "NordVPN Linux daemon"
    assert devices.async_get(device_id).manufacturer == "Nord Security"
    assert len(devices.devices) == 1
    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.parametrize("object_id", ["nordvpn_version", "owner_daemon_build"])
async def test_retired_version_is_removed_only_after_metadata_is_published(hass, daemon, wait_until, monkeypatch, object_id):
    entry, device_id = await setup_service(hass, daemon)
    devices = dr.async_get(hass)
    registry = er.async_get(hass)
    await wait_until(lambda: devices.async_get(device_id).sw_version == "6.2.0")
    retired = registry.async_get_or_create(
        "sensor",
        "nordvpn",
        f"{entry.entry_id}_version",
        config_entry=entry,
        device_id=device_id,
        suggested_object_id=object_id,
        original_name="Version",
    )
    unrelated = registry.async_get_or_create(
        "sensor",
        "nordvpn",
        f"{entry.entry_id}_other_version",
        config_entry=entry,
        device_id=device_id,
        suggested_object_id="other_version",
        original_name="Other version",
    )
    others = {e.entity_id for e in er.async_entries_for_config_entry(registry, entry.entry_id)} - {retired.entity_id}
    daemon.version_error = grpc.StatusCode.UNAVAILABLE
    daemon.push_version()
    await wait_until(lambda: entry.runtime_data.data.version is None)
    assert registry.async_get(retired.entity_id) is not None
    assert devices.async_get(device_id).sw_version == "6.2.0"
    original_remove = registry.async_remove

    def remove_after_publish(entity_id):
        assert entity_id == retired.entity_id
        assert devices.async_get(device_id).sw_version == "6.2.1"
        original_remove(entity_id)

    monkeypatch.setattr(registry, "async_remove", remove_after_publish)
    daemon.version_error = None
    daemon.version_patch = 1
    daemon.push_version()
    await wait_until(lambda: registry.async_get(retired.entity_id) is None)
    assert registry.async_get(unrelated.entity_id) is not None
    assert {e.entity_id for e in er.async_entries_for_config_entry(registry, entry.entry_id)} == others
    assert await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    assert registry.async_get(retired.entity_id) is None
    assert {e.entity_id for e in er.async_entries_for_config_entry(registry, entry.entry_id)} == others
    assert devices.async_get(device_id).sw_version == "6.2.1"
    assert await hass.config_entries.async_unload(entry.entry_id)
