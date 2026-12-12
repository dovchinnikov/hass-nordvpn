# GPLv3; attribution terms: see NOTICE.md.

"""Native pause RPC, saved timeout and HA button/select behavior."""

import asyncio
import logging

import grpc
import pytest
from homeassistant import config_entries
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError
from homeassistant.helpers import entity_registry, trigger

from custom_components.nordvpn import _transport
from custom_components.nordvpn._proto import nordvpn_pb2 as pb
from custom_components.nordvpn._transport import (
    NordVPNCommandError,
    NordVPNConnectionError,
)
from custom_components.nordvpn.button import NordVPNPauseButton
from custom_components.nordvpn.const import PAUSE_TIMEOUT_OPTIONS
from custom_components.nordvpn.coordinator import NordVPNCoordinator
from custom_components.nordvpn.select import NordVPNPauseTimeoutSelect
from custom_components.nordvpn.switch import NordVPNConnectionSwitch


async def test_automatic_reconnect_failure_triggers_automation(hass, daemon, wait_until):
    await trigger.async_setup(hass)
    daemon.state = pb.PAUSED
    result = await hass.config_entries.flow.async_init(
        "nordvpn",
        context={"source": config_entries.SOURCE_USER},
        data={"socket_path": daemon.socket_path},
    )
    entry = result["result"]
    await hass.async_block_till_done()
    event_id = "event.nordvpn_pause"
    assert hass.states.get(event_id).state == "unknown"
    received = []

    async def record(variables, context):
        received.append(variables["trigger"]["to_state"])

    remove_trigger = await trigger.async_initialize_triggers(
        hass,
        [
            {
                "platform": "event.received",
                "target": {"entity_id": event_id},
                "options": {"event_type": ["reconnect_failed"]},
            },
        ],
        record,
        "automation",
        "NordVPN reconnect failed",
        logging.getLogger(__name__).log,
    )
    assert remove_trigger is not None
    try:
        daemon.publish(pb.AppState(pause_event=pb.PauseEvent(type=123)))
        daemon.push_state(pb.DISCONNECTED)
        await wait_until(lambda: hass.states.get("sensor.nordvpn_connection").state == "disconnected")
        assert hass.states.get(event_id).state == "unknown"
        assert not received

        # Upstream AppState field 8 contains an empty message for the zero enum value.
        failure = pb.AppState.FromString(b"\x42\x00")
        daemon.publish(failure)
        daemon.publish(failure)
        await wait_until(lambda: len(received) == 2)
        assert all(state.attributes["event_type"] == "reconnect_failed" for state in received)
        assert received[0].state < received[1].state
    finally:
        remove_trigger()
        assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.parametrize("seconds", PAUSE_TIMEOUT_OPTIONS.values())
async def test_pause_rpc_sends_seconds(client, daemon, seconds):
    await client.async_pause(seconds)
    assert daemon.pause_requests == [seconds]
    assert daemon.calls == ["PauseConnection"]


@pytest.mark.parametrize("seconds", [0, -1, 1, 900.0, "15m", 2**32])
async def test_invalid_pause_never_reaches_daemon(client, daemon, seconds):
    with pytest.raises(NordVPNCommandError, match="Unsupported"):
        await client.async_pause(seconds)
    assert not daemon.pause_requests


@pytest.mark.parametrize(
    ("code", "reason"),
    [
        (2000, "must be connected"),
        (3058, "Meshnet"),
        (3000, "rejected"),
        (0, "rejected"),
        (9999, "rejected"),
    ],
)
async def test_pause_rejections(client, daemon, code, reason):
    daemon.pause_code = code
    with pytest.raises(NordVPNCommandError, match=reason) as error:
        await client.async_pause(900)
    assert error.value.code == code


async def test_pause_transport_failure(client, daemon):
    daemon.pause_error = grpc.StatusCode.UNAVAILABLE
    with pytest.raises(NordVPNConnectionError, match="PauseConnection.*UNAVAILABLE"):
        await client.async_pause(900)


async def test_pause_deadline_and_task_cancellation(client, daemon, monkeypatch):
    daemon.pause_delay = 60
    monkeypatch.setattr(_transport, "_COMMAND_TIMEOUT", 0.02)
    with pytest.raises(NordVPNConnectionError, match="DEADLINE_EXCEEDED"):
        await client.async_pause(900)
    await asyncio.wait_for(daemon.cancelled.wait(), 1)
    daemon.cancelled.clear()
    monkeypatch.setattr(_transport, "_COMMAND_TIMEOUT", 90)
    task = asyncio.create_task(client.async_pause(900))
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.wait_for(daemon.cancelled.wait(), 1)


async def test_pause_closed_client(client):
    await client.async_close()
    with pytest.raises(NordVPNConnectionError, match="closed"):
        await client.async_pause(900)


@pytest.mark.parametrize("state", [pb.DISCONNECTED, pb.CONNECTING, pb.CONNECTED, pb.PAUSED])
async def test_pause_availability_and_default(hass, entry, client, daemon, state):
    daemon.state = state
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    button = NordVPNPauseButton(coordinator)
    timeout = NordVPNPauseTimeoutSelect(coordinator)
    assert button.available is (state in {pb.CONNECTED, pb.PAUSED})
    assert button.icon == ("mdi:play" if state == pb.PAUSED else "mdi:pause")
    assert timeout.available and timeout.current_option == "15m"
    assert timeout.options == ["5m", "15m", "30m", "1h", "24h"]
    assert button.unique_id == f"{entry.entry_id}_pause"
    assert timeout.unique_id == f"{entry.entry_id}_pause_timeout"
    assert button.device_info == timeout.device_info
    assert button.entity_category is None and timeout.entity_category is None
    coordinator.last_update_success = False
    assert not button.available and not timeout.available
    await coordinator.async_shutdown()


async def test_selection_persists_without_changing_vpn(hass, entry, client, daemon):
    hass.config_entries._entries[entry.entry_id] = entry
    hass.config_entries.async_update_entry(
        entry,
        options={"country": "Netherlands", "city": "Amsterdam", "poll_interval": 7},
    )
    daemon.state = pb.CONNECTED
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    timeout = NordVPNPauseTimeoutSelect(coordinator)
    original_task = coordinator._state_task
    await timeout.async_select_option("30m")
    assert timeout.current_option == "30m"
    assert dict(entry.options) == {
        "country": "Netherlands",
        "city": "Amsterdam",
        "poll_interval": 7,
        "pause_timeout": "30m",
    }
    assert not daemon.pause_requests and not daemon.connect_requests
    assert coordinator._state_task is original_task
    with pytest.raises(ServiceValidationError):
        await timeout.async_select_option("2h")
    assert timeout.current_option == "30m"
    await coordinator.async_shutdown()
    restored = NordVPNCoordinator(hass, entry, client)
    await restored.async_refresh()
    assert restored.data.pause_timeout == "30m"
    await restored.async_shutdown()


async def test_invalid_saved_timeout_uses_default(hass, entry, client):
    hass.config_entries._entries[entry.entry_id] = entry
    hass.config_entries.async_update_entry(entry, options={"pause_timeout": "invalid"})
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    assert coordinator.data.pause_timeout == "15m"
    await coordinator.async_shutdown()


async def test_pause_waits_for_push_and_external_resume(hass, entry, client, daemon, wait_until):
    daemon.state = pb.CONNECTED
    daemon.apply_pause = False
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    button = NordVPNPauseButton(coordinator)
    switch = NordVPNConnectionSwitch(coordinator)
    await button.async_press()
    assert daemon.pause_requests == [900]
    assert coordinator.data.status.state == "connected" and switch.is_on
    daemon.push_state(pb.PAUSED)
    await wait_until(lambda: coordinator.data.status.state == "paused")
    assert switch.is_on and button.available
    assert button.icon == "mdi:play"
    daemon.push_state(pb.CONNECTED)
    await wait_until(lambda: switch.is_on and button.available)
    assert daemon.pause_requests == [900]
    await coordinator.async_shutdown()


@pytest.mark.parametrize("state", [pb.DISCONNECTED, pb.CONNECTING])
async def test_pause_requires_connected_or_paused_tunnel(hass, entry, client, daemon, state):
    daemon.state = state
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    with pytest.raises(HomeAssistantError):
        await coordinator.async_toggle_pause()
    assert not daemon.pause_requests
    await coordinator.async_shutdown()


async def test_failed_pause_preserves_connection(hass, entry, client, daemon):
    daemon.state = pb.CONNECTED
    daemon.pause_code = 3000
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    with pytest.raises(HomeAssistantError):
        await coordinator.async_toggle_pause()
    assert coordinator.data.status.state == "connected"
    await coordinator.async_shutdown()


async def test_unpause_uses_saved_destination_and_preserves_state_on_failure(hass, entry, client, daemon, wait_until):
    hass.config_entries._entries[entry.entry_id] = entry
    hass.config_entries.async_update_entry(entry, options={"country": "Netherlands", "city": "Amsterdam"})
    daemon.state = pb.PAUSED
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    await wait_until(
        lambda: (
            coordinator.data.locations is not None
            and coordinator.data.locations.city_country == "Netherlands"
            and coordinator.data.locations.cities is not None
        )
    )
    button = NordVPNPauseButton(coordinator)
    switch = NordVPNConnectionSwitch(coordinator)
    daemon.connect_codes = [3000]
    with pytest.raises(HomeAssistantError):
        await button.async_press()
    assert coordinator.data.status.state == "paused"
    assert switch.is_on and button.available and button.icon == "mdi:play"
    daemon.connect_codes = [1001, 1002]
    await button.async_press()
    assert daemon.connect_requests == ["Netherlands Amsterdam", "Netherlands Amsterdam"]
    assert not daemon.pause_requests
    assert coordinator.data.status.state == "paused"
    daemon.push_state(pb.CONNECTED)
    await wait_until(lambda: button.icon == "mdi:pause")
    assert switch.is_on and button.available
    await coordinator.async_shutdown()


async def test_pause_serializes_with_disconnect(hass, entry, client, daemon):
    daemon.state = pb.CONNECTED
    daemon.pause_delay = 0.01
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    await asyncio.gather(coordinator.async_toggle_pause(), coordinator.async_set_connected(False))
    assert [call for call in daemon.calls if call in {"PauseConnection", "Disconnect"}] == ["PauseConnection", "Disconnect"]
    await coordinator.async_shutdown()


async def test_queued_pause_rechecks_state(hass, entry, client, daemon, wait_until):
    daemon.state = pb.CONNECTED
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    await coordinator._command_lock.acquire()
    pause = asyncio.create_task(coordinator.async_toggle_pause())
    await asyncio.sleep(0)
    daemon.push_state(pb.DISCONNECTED)
    await wait_until(lambda: coordinator.data.status.state == "disconnected")
    coordinator._command_lock.release()
    with pytest.raises(HomeAssistantError):
        await pause
    assert not daemon.pause_requests
    await coordinator.async_shutdown()


async def test_native_pause_controls_reload_and_polling_options(hass, daemon, wait_until):
    daemon.state = pb.CONNECTED
    result = await hass.config_entries.flow.async_init(
        "nordvpn",
        context={"source": config_entries.SOURCE_USER},
        data={"socket_path": daemon.socket_path},
    )
    entry = result["result"]
    await hass.async_block_till_done()
    assert hass.states.get("select.nordvpn_pause_timeout").state == "15m"
    assert hass.states.get("button.nordvpn_pause").state != "unavailable"
    original_task = entry.runtime_data._state_task
    await hass.services.async_call(
        "select",
        "select_option",
        {"entity_id": "select.nordvpn_pause_timeout", "option": "30m"},
        blocking=True,
    )
    assert entry.runtime_data._state_task is original_task
    assert not daemon.pause_requests
    await hass.services.async_call("button", "press", {"entity_id": "button.nordvpn_pause"}, blocking=True)
    await wait_until(lambda: hass.states.get("sensor.nordvpn_connection").state == "paused")
    assert daemon.pause_requests == [1800]
    assert hass.states.get("switch.nordvpn_connection").state == "on"
    assert hass.states.get("button.nordvpn_pause").state != "unavailable"
    assert hass.states.get("button.nordvpn_pause").attributes["icon"] == "mdi:play"
    assert hass.states.get("button.nordvpn_pause").attributes["friendly_name"] == "NordVPN Pause"
    await hass.services.async_call(
        "select",
        "select_option",
        {"entity_id": "select.nordvpn_pause_timeout", "option": "5m"},
        blocking=True,
    )
    assert daemon.pause_requests == [1800]
    assert hass.states.get("sensor.nordvpn_connection").state == "paused"
    daemon.finish_state = pb.DISCONNECTED
    await hass.services.async_call("switch", "turn_off", {"entity_id": "switch.nordvpn_connection"}, blocking=True)
    await wait_until(lambda: hass.states.get("sensor.nordvpn_connection").state == "disconnected")
    daemon.finish_state = pb.CONNECTED
    await hass.services.async_call("switch", "turn_on", {"entity_id": "switch.nordvpn_connection"}, blocking=True)
    await wait_until(lambda: hass.states.get("switch.nordvpn_connection").state == "on")
    form = await hass.config_entries.options.async_init(entry.entry_id)
    result = await hass.config_entries.options.async_configure(form["flow_id"], user_input={"poll_interval": 7})
    assert result["type"] == "create_entry"
    await hass.async_block_till_done()
    assert entry.options["pause_timeout"] == "5m" and entry.options["poll_interval"] == 7
    assert hass.states.get("select.nordvpn_pause_timeout").state == "5m"
    assert daemon.pause_requests == [1800]
    await hass.services.async_call("button", "press", {"entity_id": "button.nordvpn_pause"}, blocking=True)
    assert daemon.pause_requests == [1800, 300]
    await wait_until(lambda: hass.states.get("sensor.nordvpn_connection").state == "paused")
    pause_calls = list(daemon.pause_requests)
    assert await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    assert hass.states.get("select.nordvpn_pause_timeout").state == "5m"
    assert hass.states.get("sensor.nordvpn_connection").state == "paused"
    assert daemon.pause_requests == pause_calls
    assert hass.states.get("button.nordvpn_pause").attributes["friendly_name"] == "NordVPN Pause"
    await hass.services.async_call("button", "press", {"entity_id": "button.nordvpn_pause"}, blocking=True)
    await wait_until(lambda: hass.states.get("sensor.nordvpn_connection").state == "connected")
    assert hass.states.get("switch.nordvpn_connection").state == "on"
    assert hass.states.get("button.nordvpn_pause").attributes["icon"] == "mdi:pause"
    assert hass.states.get("button.nordvpn_pause").attributes["friendly_name"] == "NordVPN Pause"
    assert daemon.pause_requests == pause_calls
    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.parametrize("initial_state", [pb.CONNECTED, pb.PAUSED])
async def test_fixed_pause_name_and_id_across_states_and_reload(hass, daemon, wait_until, initial_state):
    daemon.state = initial_state
    result = await hass.config_entries.flow.async_init(
        "nordvpn",
        context={"source": config_entries.SOURCE_USER},
        data={"socket_path": daemon.socket_path},
    )
    entry = result["result"]
    await hass.async_block_till_done()
    registry = entity_registry.async_get(hass)
    entity_id = "button.nordvpn_pause"
    unique_id = f"{entry.entry_id}_pause"
    assert registry.async_get_entity_id("button", "nordvpn", unique_id) == entity_id
    initial_name = "Pause"
    assert hass.states.get(entity_id).attributes["friendly_name"] == "NordVPN " + initial_name
    assert registry.async_get(entity_id).original_name == initial_name
    next_state = pb.CONNECTED if initial_state == pb.PAUSED else pb.PAUSED
    next_name = "Pause"
    daemon.push_state(next_state)
    await wait_until(lambda: hass.states.get(entity_id).attributes["friendly_name"] == "NordVPN " + next_name)
    assert registry.async_get(entity_id).original_name == next_name
    assert await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    assert hass.states.get(entity_id).attributes["friendly_name"] == "NordVPN " + next_name
    buttons = [e for e in entity_registry.async_entries_for_config_entry(registry, entry.entry_id) if e.domain == "button"]
    assert len(buttons) == 1 and buttons[0].entity_id == entity_id
    assert buttons[0].unique_id == unique_id
    assert hass.states.get("button.nordvpn_unpause") is None
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_user_assigned_name_survives_pause_and_unpause(hass, daemon, wait_until):
    daemon.state = pb.CONNECTED
    result = await hass.config_entries.flow.async_init(
        "nordvpn",
        context={"source": config_entries.SOURCE_USER},
        data={"socket_path": daemon.socket_path},
    )
    entry = result["result"]
    await hass.async_block_till_done()
    registry = entity_registry.async_get(hass)
    entity_id = "button.nordvpn_pause"
    registry.async_update_entity(entity_id, name="My VPN action")
    await wait_until(lambda: "My VPN action" in hass.states.get(entity_id).attributes["friendly_name"])
    custom_name = hass.states.get(entity_id).attributes["friendly_name"]
    await hass.services.async_call("button", "press", {"entity_id": entity_id}, blocking=True)
    await wait_until(lambda: hass.states.get("sensor.nordvpn_connection").state == "paused")
    assert registry.async_get(entity_id).original_name == "Pause"
    assert registry.async_get(entity_id).name == "My VPN action"
    assert hass.states.get(entity_id).attributes["friendly_name"] == custom_name
    daemon.finish_state = pb.CONNECTED
    await hass.services.async_call("button", "press", {"entity_id": entity_id}, blocking=True)
    await wait_until(lambda: hass.states.get("sensor.nordvpn_connection").state == "connected")
    assert registry.async_get(entity_id).original_name == "Pause"
    assert hass.states.get(entity_id).attributes["friendly_name"] == custom_name
    assert await hass.config_entries.async_unload(entry.entry_id)
