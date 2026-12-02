# GPLv3; attribution terms: see NOTICE.md.

"""Native availability across all entities and scoped retired-sensor cleanup."""

import grpc
import pytest
from homeassistant import config_entries
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers import entity_registry as er

from custom_components.nordvpn import coordinator as coordinator_module
from custom_components.nordvpn._proto import nordvpn_pb2 as pb


async def setup_entry(hass, daemon):
    result = await hass.config_entries.flow.async_init(
        "nordvpn",
        context={"source": config_entries.SOURCE_USER},
        data={"socket_path": daemon.socket_path},
    )
    await hass.async_block_till_done()
    return result["result"]


async def test_every_enabled_entity_is_unavailable_during_daemon_loss(hass, daemon, wait_until, monkeypatch):
    daemon.protocol = pb.VPN_PROTOCOL_NORDWHISPER
    daemon.setting_values["auto_connect"] = True
    monkeypatch.setattr(coordinator_module, "_RECONNECT_INITIAL_DELAY", 0.02)
    daemon.state = pb.CONNECTED
    daemon.details = {
        "country": "Netherlands",
        "city": "Amsterdam",
        "hostname": "nl1.nordvpn.com",
        "ip": "192.0.2.1",
        "name": "Netherlands #1",
        "vpn_protocol": pb.VPN_PROTOCOL_NORDLYNX,
        "download": 1000,
        "upload": 2000,
        "uptime": 30_000_000_000,
        "postQuantum": False,
    }
    entry = await setup_entry(hass, daemon)
    registry = er.async_get(hass)
    for entity in er.async_entries_for_config_entry(registry, entry.entry_id):
        if entity.disabled_by is not None:
            registry.async_update_entity(entity.entity_id, disabled_by=None)
    assert await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    entities = er.async_entries_for_config_entry(registry, entry.entry_id)
    entity_ids = {e.entity_id for e in entities}
    assert len(entity_ids) == 36
    assert {e.entity_id for e in entities if e.domain == "binary_sensor"} == {"binary_sensor.nordvpn_daemon_update_available"}
    await wait_until(lambda: all(hass.states.get(e) is not None and hass.states.get(e).state != "unavailable" for e in entity_ids))
    controls = [hass.states.get(e.entity_id) for e in entities if e.domain in {"switch", "select"}]
    assert len(controls) == 21
    for control in controls:
        assert isinstance(control.attributes.get("description"), str)
        assert control.attributes["description"].strip()
        assert "description" in control.state_info["unrecorded_attributes"]
    devices = dr.async_get(hass)
    device = devices.async_get_device_by_identifier(("nordvpn", entry.entry_id), entry.entry_id)
    await wait_until(lambda: devices.async_get(device.id).sw_version == "6.1.0")
    daemon.subscription_error = grpc.StatusCode.UNAVAILABLE
    daemon.publish(grpc.StatusCode.UNAVAILABLE)
    await wait_until(lambda: all(hass.states.get(e).state == "unavailable" for e in entity_ids))
    assert devices.async_get(device.id).sw_version == "6.1.0"
    assert hass.states.get("binary_sensor.nordvpn_daemon_availability") is None
    daemon.auto_connect_destination = {
        "country": "United States",
        "country_code": "US",
        "city": "New York",
        "server_group": pb.NW_OBFUSCATED,
    }
    daemon.subscription_error = None
    await wait_until(lambda: all(hass.states.get(e).state != "unavailable" for e in entity_ids))
    assert {e.entity_id for e in er.async_entries_for_config_entry(registry, entry.entry_id)} == entity_ids
    assert hass.states.get("switch.nordvpn_connection").state == "on"
    assert hass.states.get("sensor.nordvpn_connection").state == "connected"
    assert hass.states.get("select.nordvpn_auto_connect_country").state == "United States"
    assert hass.states.get("select.nordvpn_auto_connect_city").state == "New York"
    assert hass.states.get("select.nordvpn_auto_connect_group").state == "obfuscated"
    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.parametrize("object_id", ["nordvpn_daemon_availability", "owner_daemon_link"])
@pytest.mark.parametrize("daemon_unreachable", [False, True])
async def test_retired_availability_registration_is_removed_without_touching_others(
    hass, daemon, wait_until, object_id, daemon_unreachable
):
    entry = await setup_entry(hass, daemon)
    registry = er.async_get(hass)
    retired = registry.async_get_or_create(
        "binary_sensor",
        "nordvpn",
        f"{entry.entry_id}_daemon_availability",
        config_entry=entry,
        suggested_object_id=object_id,
        original_name="Daemon availability",
    )
    retired.write_unavailable_state(hass)
    unrelated = registry.async_get_or_create(
        "binary_sensor",
        "nordvpn",
        f"{entry.entry_id}_other_health",
        config_entry=entry,
        suggested_object_id="other_health",
        original_name="Other health",
    )
    others = {e.entity_id for e in er.async_entries_for_config_entry(registry, entry.entry_id)} - {retired.entity_id}
    if daemon_unreachable:
        daemon.subscription_error = grpc.StatusCode.UNAVAILABLE
    await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    assert registry.async_get(retired.entity_id) is None
    await wait_until(lambda: hass.states.get(retired.entity_id) is None)
    assert registry.async_get(unrelated.entity_id) is not None
    assert {e.entity_id for e in er.async_entries_for_config_entry(registry, entry.entry_id)} == others
    if daemon_unreachable:
        daemon.subscription_error = None
        assert await hass.config_entries.async_reload(entry.entry_id)
        await hass.async_block_till_done()
    assert registry.async_get(retired.entity_id) is None
    assert await hass.config_entries.async_unload(entry.entry_id)
