# GPLv3; attribution terms: see NOTICE.md.

"""Protocol selection uses the real socket API and daemon-confirmed preferences."""

import asyncio
from dataclasses import replace

import grpc
import pytest
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError
from homeassistant.helpers.entity import EntityCategory

from custom_components.nordvpn import _transport
from custom_components.nordvpn._daemon_models import NordVPNSetting
from custom_components.nordvpn._proto import nordvpn_pb2 as pb
from custom_components.nordvpn._transport import (
    NordVPNCommandError,
    NordVPNConnectionError,
)
from custom_components.nordvpn.coordinator import NordVPNCoordinator
from custom_components.nordvpn.select import NordVPNProtocolSelect

PROTOCOLS = [
    ("NordLynx", pb.VPN_PROTOCOL_NORDLYNX, b"\x08\x01"),
    ("OpenVPN (UDP)", pb.VPN_PROTOCOL_OPENVPN_UDP, b"\x08\x02"),
    ("OpenVPN (TCP)", pb.VPN_PROTOCOL_OPENVPN_TCP, b"\x08\x03"),
    ("NordWhisper", pb.VPN_PROTOCOL_NORDWHISPER, b"\x08\x04"),
]


@pytest.mark.parametrize(("option", "value", "wire"), PROTOCOLS)
async def test_protocol_snapshot_and_metadata(hass, entry, client, daemon, option, value, wire):
    daemon.protocol = value
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    select = NordVPNProtocolSelect(coordinator)
    assert select.options == [item[0] for item in PROTOCOLS]
    assert select.current_option == option
    assert select.available
    assert select.entity_category == EntityCategory.CONFIG
    assert select.icon == "mdi:tune-variant"
    assert select.unique_id == f"{entry.entry_id}_protocol"
    assert select.device_info["identifiers"] == {("nordvpn", entry.entry_id)}
    assert coordinator.update_interval is None
    assert "SetVPNProtocol" not in daemon.calls
    await coordinator.async_shutdown()


@pytest.mark.parametrize(("option", "value", "wire"), PROTOCOLS)
async def test_protocol_setter_wire_and_push(hass, entry, client, daemon, wait_until, option, value, wire):
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    select = NordVPNProtocolSelect(coordinator)
    await select.async_select_option(option)
    await wait_until(lambda: select.current_option == option)
    assert daemon.protocol_requests == [wire]
    assert daemon.calls.count("Settings") == 1
    assert "Connect" not in daemon.calls and "Disconnect" not in daemon.calls
    await coordinator.async_shutdown()


async def test_selection_does_not_guess_or_change_active_tunnel(hass, entry, client, daemon, wait_until):
    daemon.state = pb.CONNECTED
    daemon.details = {"vpn_protocol": pb.VPN_PROTOCOL_NORDLYNX}
    daemon.apply_protocol = False
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    select = NordVPNProtocolSelect(coordinator)
    await select.async_select_option("OpenVPN (TCP)")
    assert select.current_option == "NordLynx"
    assert coordinator.data.status.current_technology == "NordLynx"
    assert coordinator.data.status.current_protocol == "UDP"
    daemon.push_settings(pb.VPN_PROTOCOL_OPENVPN_TCP)
    await wait_until(lambda: select.current_option == "OpenVPN (TCP)")
    assert coordinator.data.status.current_technology == "NordLynx"
    assert coordinator.data.status.current_protocol == "UDP"
    assert daemon.calls.count("Settings") == 1
    assert "Connect" not in daemon.calls and "Disconnect" not in daemon.calls
    await coordinator.async_shutdown()


@pytest.mark.parametrize("value", [0, 99])
async def test_unknown_protocol_unavailable(hass, entry, client, daemon, value):
    daemon.protocol = value
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    select = NordVPNProtocolSelect(coordinator)
    assert select.current_option is None
    assert not select.available
    assert len(select.options) == 4
    coordinator.async_set_updated_data(
        replace(
            coordinator.data,
            settings=replace(coordinator.data.settings, protocol="NordLynx"),
        )
    )
    assert select.available
    coordinator.last_update_success = False
    assert not select.available
    await coordinator.async_shutdown()


async def test_protocol_noop_is_success_without_assuming_state(hass, entry, client, daemon):
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    select = NordVPNProtocolSelect(coordinator)
    daemon.protocol_response_code = 2000
    await select.async_select_option("OpenVPN (TCP)")
    assert select.current_option == "NordLynx"
    assert select.available
    await coordinator.async_shutdown()


@pytest.mark.parametrize("code", [0, 1001, 1002, 3000, 3004, 3049, 3050, 3071, 3081, 9999])
async def test_protocol_rejection_preserves_state(hass, entry, client, daemon, code):
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    before = coordinator.data.settings
    daemon.protocol_response_code = code
    with pytest.raises(HomeAssistantError) as error:
        await coordinator.async_set_protocol("OpenVPN (UDP)")
    assert error.value.translation_key == "command_failed"
    assert str(code) in error.value.translation_placeholders["error"]
    assert coordinator.data.settings is before
    assert coordinator.last_update_success
    assert "SetPostQuantum" not in daemon.calls and "SetAutoConnect" not in daemon.calls
    await coordinator.async_shutdown()


@pytest.mark.parametrize(
    ("code", "reason"),
    [(3049, "Post-quantum VPN"), (3050, "unavailable"), (3081, "auto-connect")],
)
async def test_protocol_rejection_explains_dependency(client, daemon, code, reason):
    daemon.protocol_response_code = code
    with pytest.raises(NordVPNCommandError, match=reason) as error:
        await client.async_set_protocol("NordWhisper")
    assert error.value.code == code


@pytest.mark.parametrize("value", ["", "NordLynx UDP", "invalid"])
async def test_invalid_protocol_never_reaches_daemon(client, daemon, value):
    with pytest.raises(NordVPNCommandError, match="Unsupported"):
        await client.async_set_protocol(value)
    assert not daemon.protocol_requests


@pytest.mark.parametrize("status", [grpc.StatusCode.PERMISSION_DENIED, grpc.StatusCode.UNAVAILABLE])
async def test_protocol_rpc_error(client, daemon, status):
    daemon.protocol_error = status
    with pytest.raises(NordVPNConnectionError, match=status.name):
        await client.async_set_protocol("NordWhisper")


async def test_protocol_deadline(client, daemon, monkeypatch):
    daemon.protocol_delay = 60
    monkeypatch.setattr(_transport, "_COMMAND_TIMEOUT", 0.02)
    with pytest.raises(NordVPNConnectionError, match="DEADLINE_EXCEEDED"):
        await client.async_set_protocol("NordWhisper")
    await asyncio.wait_for(daemon.cancelled.wait(), 1)


async def test_protocol_cancellation_unlocks_commands(hass, entry, client, daemon, wait_until):
    daemon.protocol_delay = 60
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    task = asyncio.create_task(coordinator.async_set_protocol("NordWhisper"))
    await asyncio.wait_for(daemon.started.wait(), 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.wait_for(daemon.cancelled.wait(), 1)
    daemon.protocol_delay = 0
    await coordinator.async_set_protocol("OpenVPN (TCP)")
    await wait_until(lambda: coordinator.data.settings.protocol == "OpenVPN (TCP)")
    assert coordinator.last_update_success
    await coordinator.async_shutdown()


async def test_protocol_closed_client(client):
    await client.async_close()
    with pytest.raises(NordVPNConnectionError, match="closed"):
        await client.async_set_protocol("NordLynx")


async def test_protocol_shares_connection_and_setting_lock(hass, entry, client, daemon):
    daemon.protocol_delay = 0.01
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    await asyncio.gather(
        coordinator.async_set_protocol("OpenVPN (UDP)"),
        coordinator.async_set_setting(NordVPNSetting.POST_QUANTUM, True),
        coordinator.async_set_connected(True),
    )
    assert [call for call in daemon.calls if call in {"SetVPNProtocol", "SetPostQuantum", "Connect"}] == [
        "SetVPNProtocol",
        "SetPostQuantum",
        "Connect",
    ]
    await coordinator.async_shutdown()


async def test_ha_selector_services_and_external_changes(hass, daemon, wait_until):
    from homeassistant import config_entries
    from homeassistant.helpers import entity_registry

    result = await hass.config_entries.flow.async_init(
        "nordvpn",
        context={"source": config_entries.SOURCE_USER},
        data={"socket_path": daemon.socket_path},
    )
    await hass.async_block_till_done()
    entry = result["result"]
    entity_id = "select.nordvpn_protocol"
    state = hass.states.get(entity_id)
    assert state.state == "NordLynx"
    assert state.attributes["friendly_name"] == "NordVPN Protocol"
    assert state.attributes["options"] == [item[0] for item in PROTOCOLS]
    assert entity_registry.async_get(hass).async_get(entity_id).entity_category == EntityCategory.CONFIG
    for option, value, wire in PROTOCOLS:
        await hass.services.async_call(
            "select",
            "select_option",
            {"entity_id": entity_id, "option": option},
            blocking=True,
        )
        await wait_until(lambda option=option: hass.states.get(entity_id).state == option)
        assert daemon.protocol_requests[-1] == wire
    requests = list(daemon.protocol_requests)
    with pytest.raises(ServiceValidationError):
        await hass.services.async_call(
            "select",
            "select_option",
            {"entity_id": entity_id, "option": "invalid"},
            blocking=True,
        )
    assert daemon.protocol_requests == requests
    daemon.push_settings(pb.VPN_PROTOCOL_OPENVPN_TCP)
    await wait_until(lambda: hass.states.get(entity_id).state == "OpenVPN (TCP)")
    assert hass.states.get("sensor.nordvpn_protocol") is None
    daemon.protocol_response_code = 3049
    with pytest.raises(HomeAssistantError):
        await hass.services.async_call(
            "select",
            "select_option",
            {"entity_id": entity_id, "option": "NordWhisper"},
            blocking=True,
        )
    assert hass.states.get(entity_id).state == "OpenVPN (TCP)"
    daemon.push_settings(99)
    await wait_until(lambda: hass.states.get(entity_id).state == "unavailable")
    assert await hass.config_entries.async_unload(entry.entry_id)
