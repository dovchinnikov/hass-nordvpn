# GPLv3; attribution terms: see NOTICE.md.

"""Set up, retry, unload and close owned resources."""

import asyncio
from unittest.mock import AsyncMock, patch

import grpc
import pytest
from homeassistant.config_entries import ConfigEntryState
from homeassistant.exceptions import ConfigEntryNotReady

from custom_components.nordvpn import async_setup_entry, async_unload_entry


async def test_switch_service_can_interrupt_connecting(hass, daemon, wait_until):
    """A second HA switch action cancels a still-running turn-on action."""
    from homeassistant import config_entries

    daemon.connect_pending = True
    result = await hass.config_entries.flow.async_init(
        "nordvpn",
        context={"source": config_entries.SOURCE_USER},
        data={"socket_path": daemon.socket_path},
    )
    entry = result["result"]
    await hass.async_block_till_done()
    connect = asyncio.create_task(
        hass.services.async_call(
            "switch",
            "turn_on",
            {"entity_id": "switch.nordvpn_connection"},
            blocking=True,
        )
    )
    try:
        await wait_until(
            lambda: (
                hass.states.get("sensor.nordvpn_connection").state == "connecting"
                and hass.states.get("switch.nordvpn_connection").state == "on"
            )
        )
        assert not connect.done()
        await asyncio.wait_for(
            hass.services.async_call(
                "switch",
                "turn_off",
                {"entity_id": "switch.nordvpn_connection"},
                blocking=True,
            ),
            1,
        )
        await asyncio.wait_for(connect, 1)
        await wait_until(
            lambda: (
                hass.states.get("sensor.nordvpn_connection").state == "disconnected"
                and hass.states.get("switch.nordvpn_connection").state == "off"
            )
        )
        assert "ConnectCancel" in daemon.calls
    finally:
        connect.cancel()
        await asyncio.gather(connect, return_exceptions=True)
        assert await hass.config_entries.async_unload(entry.entry_id)


async def test_setup_unload_read_only(hass, entry, daemon, wait_until):
    object.__setattr__(entry, "state", ConfigEntryState.SETUP_IN_PROGRESS)
    with patch.object(hass.config_entries, "async_forward_entry_setups", new_callable=AsyncMock) as forward:
        assert await async_setup_entry(hass, entry)
    forward.assert_awaited_once()
    task = entry.runtime_data._state_task
    with patch.object(
        hass.config_entries,
        "async_unload_platforms",
        new_callable=AsyncMock,
        return_value=True,
    ):
        assert await async_unload_entry(hass, entry)
    assert entry.runtime_data.client._closed
    assert task.done()
    await wait_until(lambda: not daemon.subscribers)
    assert daemon.connection_calls == ["SubscribeToStateChanges", "Settings"]


async def test_initial_read_failure_closes_channel(hass, entry, daemon, client):
    object.__setattr__(entry, "state", ConfigEntryState.SETUP_IN_PROGRESS)
    daemon.subscription_error = grpc.StatusCode.UNAVAILABLE
    with (
        patch("custom_components.nordvpn.NordVPNClient", return_value=client),
        pytest.raises(ConfigEntryNotReady),
    ):
        await async_setup_entry(hass, entry)
    assert client._closed


async def test_unload_failure_retains_subscription(hass, entry, daemon, wait_until):
    object.__setattr__(entry, "state", ConfigEntryState.SETUP_IN_PROGRESS)
    with patch.object(hass.config_entries, "async_forward_entry_setups", new_callable=AsyncMock):
        await async_setup_entry(hass, entry)
    with patch.object(
        hass.config_entries,
        "async_unload_platforms",
        new_callable=AsyncMock,
        return_value=False,
    ):
        assert not await async_unload_entry(hass, entry)
    assert not entry.runtime_data.client._closed
    daemon.push_state(3)
    await wait_until(lambda: entry.runtime_data.data.status.state == "connected")
    await entry.runtime_data.async_shutdown()
    await entry.runtime_data.client.async_close()


async def test_native_flow_setup_reload_unload(hass, daemon, wait_until, monkeypatch):
    """Update real HA entities through the subscription, without refresh calls."""
    from homeassistant import config_entries
    from homeassistant.helpers import device_registry, entity_registry

    from custom_components.nordvpn import coordinator as coordinator_module

    monkeypatch.setattr(coordinator_module, "_RECONNECT_INITIAL_DELAY", 0.02)
    result = await hass.config_entries.flow.async_init(
        "nordvpn",
        context={"source": config_entries.SOURCE_USER},
        data={"socket_path": daemon.socket_path},
    )
    assert result["type"] == "create_entry"
    await hass.async_block_till_done()
    entry = result["result"]
    assert entry.state == ConfigEntryState.LOADED
    registry = entity_registry.async_get(hass)
    entities = entity_registry.async_entries_for_config_entry(registry, entry.entry_id)
    assert len(entities) == 37
    assert {entity.domain for entity in entities} == {
        "binary_sensor",
        "sensor",
        "switch",
        "select",
        "button",
        "event",
    }
    assert len({entity.device_id for entity in entities}) == 1
    assert len(device_registry.async_get(hass).devices) == 1
    disabled = [entity for entity in entities if entity.disabled_by is not None]
    assert all(entity.disabled_by == "integration" for entity in disabled)
    disabled_sensors = [entity for entity in disabled if entity.domain == "sensor"]
    assert len(disabled_sensors) == 11
    assert all("_connection_" in entity.unique_id for entity in disabled_sensors)
    assert {entity.entity_id for entity in disabled if entity.domain != "sensor"} == {
        "switch.nordvpn_arp_ignore",
        "switch.nordvpn_auto_connect",
        "switch.nordvpn_firewall",
        "switch.nordvpn_kill_switch",
        "switch.nordvpn_lan_discovery",
        "switch.nordvpn_meshnet",
        "switch.nordvpn_real_time_protection",
        "switch.nordvpn_routing",
        "select.nordvpn_auto_connect_city",
        "select.nordvpn_auto_connect_country",
        "select.nordvpn_auto_connect_group",
    }
    assert all(hass.states.get(entity.entity_id) is None for entity in disabled)
    enabled = [entity for entity in entities if entity.disabled_by is None]
    assert all(hass.states.get(entity.entity_id) is not None for entity in enabled)
    assert registry.async_get("sensor.nordvpn_connection").unique_id == (f"{entry.entry_id}_status")
    assert hass.states.get("sensor.nordvpn_status") is None
    controls = [entity for entity in entities if entity.unique_id in {f"{entry.entry_id}_connection", f"{entry.entry_id}_status"}]
    original_ids = {entity.unique_id for entity in entities}
    original_task = entry.runtime_data._state_task
    assert await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    assert original_task.done()
    assert {entity.unique_id for entity in entity_registry.async_entries_for_config_entry(registry, entry.entry_id)} == original_ids
    daemon.push_state(3)
    await wait_until(lambda: {hass.states.get(entity.entity_id).state for entity in controls} == {"on", "connected"})
    daemon.subscription_error = grpc.StatusCode.UNAVAILABLE
    daemon.publish(grpc.StatusCode.UNAVAILABLE)
    await wait_until(lambda: {hass.states.get(entity.entity_id).state for entity in enabled} == {"unavailable"})
    daemon.state = 4
    daemon.subscription_error = None
    await wait_until(lambda: {hass.states.get(entity.entity_id).state for entity in controls} == {"on", "paused"})
    client = entry.runtime_data.client
    assert await hass.config_entries.async_unload(entry.entry_id)
    assert client._closed
    await wait_until(lambda: not daemon.subscribers)
    assert set(daemon.connection_calls) <= {
        "SubscribeToStateChanges",
        "Settings",
        "Status",
    }
