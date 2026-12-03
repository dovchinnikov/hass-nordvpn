# GPLv3; attribution terms: see NOTICE.md.

"""Exercise settings wire formats, push confirmation and HA service behavior."""

import asyncio
from dataclasses import replace

import grpc
import pytest
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.entity import EntityCategory

from custom_components.nordvpn import _transport
from custom_components.nordvpn._daemon_models import (
    ConnectionState,
    NordVPNSetting,
    NordVPNSettings,
    NordVPNStatus,
)
from custom_components.nordvpn._proto import nordvpn_pb2 as pb
from custom_components.nordvpn._transport import (
    NordVPNCommandError,
    NordVPNConnectionError,
)
from custom_components.nordvpn.coordinator import NordVPNCoordinator, NordVPNData
from custom_components.nordvpn.switch import SETTINGS, NordVPNSettingSwitch

# Expected wire bytes are independent of our reduced schema. In particular,
# SetKillSwitch uses protobuf field 2, while the other boolean setters use 1.
COMMANDS = [
    ("post_quantum", "postquantum_vpn", "SetPostQuantum", b"\x08\x01"),
    (
        "real_time_protection",
        "real_time_protection",
        "SetRealTimeProtection",
        b"\x08\x01",
    ),
    ("auto_connect", "auto_connect", "SetAutoConnect", b"\x08\x01"),
    ("lan_discovery", "lan_discovery", "SetLANDiscovery", b"\x08\x01"),
    ("firewall", "firewall", "SetFirewall", b"\x08\x01"),
    ("kill_switch", "kill_switch", "SetKillSwitch", b"\x10\x01"),
    ("routing", "routing", "SetRouting", b"\x08\x01"),
    ("arp_ignore", "arp_ignore", "SetARPIgnore", b"\x08\x01"),
    ("ech", "ech", "SetECH", b"\x08\x01"),
]


@pytest.mark.parametrize(("setting", "field", "method", "wire"), COMMANDS)
@pytest.mark.parametrize("enabled", [True, False])
async def test_setting_commands_use_correct_wire_and_pushed_state(
    hass, entry, client, daemon, wait_until, setting, field, method, wire, enabled
):
    if setting == NordVPNSetting.ECH:
        daemon.protocol = pb.VPN_PROTOCOL_NORDWHISPER
    daemon.setting_values[field] = not enabled
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    switch = NordVPNSettingSwitch(coordinator, next(item for item in SETTINGS if item.key == setting))
    assert switch.is_on is not enabled
    assert switch.entity_category == EntityCategory.CONFIG
    assert switch.unique_id == f"{entry.entry_id}_{setting}"
    assert switch.device_info["identifiers"] == {("nordvpn", entry.entry_id)}
    assert switch.icon
    if enabled:
        await switch.async_turn_on()
    else:
        await switch.async_turn_off()
    await wait_until(lambda: switch.is_on is enabled)
    assert daemon.setting_requests == [(method, wire if enabled else b"")]
    assert daemon.calls.count("Settings") == (2 if setting == NordVPNSetting.AUTO_CONNECT and enabled else 1)
    assert "Connect" not in daemon.calls and "Disconnect" not in daemon.calls
    await coordinator.async_shutdown()


@pytest.mark.parametrize(("setting", "field", "method", "wire"), COMMANDS)
async def test_setting_commands_do_not_guess_state(hass, entry, client, daemon, wait_until, setting, field, method, wire):
    if setting == NordVPNSetting.ECH:
        daemon.protocol = pb.VPN_PROTOCOL_NORDWHISPER
    daemon.apply_settings = False
    daemon.setting_values[field] = False
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    await coordinator.async_set_setting(NordVPNSetting(setting), True)
    assert getattr(coordinator.data.settings, setting) is False
    daemon.push_setting(field, True)
    await wait_until(lambda: getattr(coordinator.data.settings, setting) is True)
    assert daemon.calls.count("Settings") == (2 if setting == NordVPNSetting.AUTO_CONNECT else 1)
    await coordinator.async_shutdown()


@pytest.mark.parametrize("setting", list(NordVPNSetting))
async def test_missing_settings_unavailable(hass, entry, client, setting):
    coordinator = NordVPNCoordinator(hass, entry, client)
    coordinator.async_set_updated_data(NordVPNData(NordVPNStatus(ConnectionState.DISCONNECTED), NordVPNSettings("NordLynx")))
    switch = NordVPNSettingSwitch(coordinator, next(item for item in SETTINGS if item.key == setting))
    assert switch.available is (setting == NordVPNSetting.ANALYTICS_CONSENT)
    assert switch.is_on is None
    coordinator.async_set_updated_data(
        replace(
            coordinator.data,
            settings=replace(coordinator.data.settings, **{setting: False}),
        )
    )
    assert switch.available
    assert switch.is_on is False
    coordinator.last_update_success = False
    assert not switch.available
    await coordinator.async_shutdown()


def test_settings_snapshot_decodes_all_fields_and_distinguishes_missing_autoconnect():
    # Encoded independently with the field numbers from NordVPN 6.1.0.
    settings = NordVPNSettings.from_proto(
        pb.Settings.FromString(
            b"\x10\x01\x18\x01\x22\x02\x08\x01\x30\x01\x38\x01\x48\x01\x58\x01\x68\x01\x88\x01\x01\x98\x01\x01\xa0\x01\x01\xa8\x01\x04"
        )
    )
    assert settings.protocol == "NordWhisper"
    assert all(getattr(settings, setting) is True for setting in NordVPNSetting)
    missing = NordVPNSettings.from_proto(pb.Settings())
    assert missing.auto_connect is None
    assert missing.firewall is False
    assert missing.analytics_consent is None
    assert NordVPNSettings.from_proto(pb.Settings(analytics_consent=2)).analytics_consent is False
    assert NordVPNSettings.from_proto(pb.Settings(ech=True)).ech is None


@pytest.mark.parametrize(
    "setting",
    [
        NordVPNSetting.POST_QUANTUM,
        NordVPNSetting.AUTO_CONNECT,
        NordVPNSetting.FIREWALL,
        NordVPNSetting.KILL_SWITCH,
        NordVPNSetting.ROUTING,
        NordVPNSetting.ARP_IGNORE,
        NordVPNSetting.ECH,
        NordVPNSetting.ANALYTICS_CONSENT,
    ],
)
@pytest.mark.parametrize("code", [1000, 2000])
async def test_payload_success_and_noop(client, daemon, setting, code):
    daemon.setting_response = pb.Payload(type=code)
    await client.async_set_setting(setting, True)


@pytest.mark.parametrize(
    ("setting", "code", "reason"),
    [
        (NordVPNSetting.ROUTING, 3017, "Turn off Meshnet"),
        (NordVPNSetting.ARP_IGNORE, 3056, "ARP ignore"),
        (NordVPNSetting.ECH, 3074, "requires NordWhisper"),
        (NordVPNSetting.ECH, 3075, "disabled Encrypted Client Hello"),
    ],
)
async def test_new_switches_report_daemon_rejections(client, daemon, setting, code, reason):
    daemon.setting_response = pb.Payload(type=code)
    with pytest.raises(NordVPNCommandError, match=reason) as error:
        await client.async_set_setting(setting, True)
    assert error.value.code == code


@pytest.mark.parametrize("enabled", [False, True])
async def test_meshnet_commands_use_meshnet_service_and_wait_for_push(hass, entry, client, daemon, wait_until, enabled):
    daemon.setting_values["meshnet"] = not enabled
    daemon.apply_settings = False
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()

    await coordinator.async_set_setting(NordVPNSetting.MESHNET, enabled)
    assert coordinator.data.settings.meshnet is not enabled
    assert daemon.setting_requests == [
        ("EnableMeshnet" if enabled else "DisableMeshnet", b""),
    ]
    assert daemon.calls.count("GetFeatureToggles") == int(enabled)

    daemon.push_setting("meshnet", enabled)
    await wait_until(lambda: coordinator.data.settings.meshnet is enabled)
    assert daemon.calls.count("Settings") == 1
    await coordinator.async_shutdown()


async def test_meshnet_activation_requires_feature_flag(client, daemon):
    daemon.meshnet_feature_enabled = False
    with pytest.raises(NordVPNCommandError, match="disabled Meshnet"):
        await client.async_set_setting(NordVPNSetting.MESHNET, True)
    assert daemon.calls == ["GetFeatureToggles"]
    await client.async_set_setting(NordVPNSetting.MESHNET, False)
    assert daemon.calls == ["GetFeatureToggles", "DisableMeshnet"]


@pytest.mark.parametrize(
    ("enabled", "response", "reason"),
    [
        (True, pb.MeshnetResponse(meshnet_error=pb.MESHNET_ALREADY_ENABLED), None),
        (False, pb.MeshnetResponse(meshnet_error=pb.MESHNET_ALREADY_DISABLED), None),
        (True, pb.MeshnetResponse(service_error=pb.MESHNET_NOT_LOGGED_IN), "Sign in"),
        (
            True,
            pb.MeshnetResponse(meshnet_error=pb.MESHNET_CONFLICT_WITH_PQ),
            "Turn off Post-quantum",
        ),
        (
            True,
            pb.MeshnetResponse(meshnet_error=pb.MESHNET_CONFLICT_WITH_PQ_SERVER),
            "Disconnect",
        ),
        (
            True,
            pb.MeshnetResponse(meshnet_error=pb.MESHNET_ALREADY_DISABLED),
            "meshnet_error",
        ),
        (False, pb.MeshnetResponse(), "no result"),
    ],
)
async def test_meshnet_rpc_responses(client, daemon, enabled, response, reason):
    daemon.meshnet_response = response
    if reason is None:
        await client.async_set_setting(NordVPNSetting.MESHNET, enabled)
    else:
        with pytest.raises(NordVPNCommandError, match=reason):
            await client.async_set_setting(NordVPNSetting.MESHNET, enabled)


@pytest.mark.parametrize("code", [0, 1002, 3000, 3004, 3017, 3023, 3048, 3049, 3071, 9999])
async def test_payload_rejection_does_not_change_state(hass, entry, client, daemon, code):
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    daemon.setting_response = pb.Payload(type=code)
    with pytest.raises(HomeAssistantError) as error:
        await coordinator.async_set_setting(NordVPNSetting.FIREWALL, True)
    assert error.value.translation_key == "command_failed"
    assert str(code) in error.value.translation_placeholders["error"]
    assert coordinator.data.settings.firewall is False
    assert coordinator.last_update_success
    await coordinator.async_shutdown()


@pytest.mark.parametrize(
    ("setting", "response_type", "status_field"),
    [
        (
            NordVPNSetting.REAL_TIME_PROTECTION,
            pb.SetRealTimeProtectionResponse,
            "set_real_time_protection_status",
        ),
        (
            NordVPNSetting.LAN_DISCOVERY,
            pb.SetLANDiscoveryResponse,
            "set_lan_discovery_status",
        ),
    ],
)
@pytest.mark.parametrize(
    "result",
    [
        "configured",
        "reset",
        "already_set",
        "failure",
        "config_error",
        "unknown_error",
        "unknown_status",
        "empty",
    ],
)
async def test_oneof_responses(client, daemon, setting, response_type, status_field, result):
    values = {
        "configured": {status_field: 0},
        "reset": {status_field: 1},
        "already_set": {"error_code": 2},
        "failure": {"error_code": 0},
        "config_error": {"error_code": 1},
        "unknown_error": {"error_code": 99},
        "unknown_status": {status_field: 99},
        "empty": {},
    }
    daemon.setting_response = response_type(**values[result])
    if result in {"configured", "reset", "already_set"}:
        await client.async_set_setting(setting, True)
    else:
        with pytest.raises(NordVPNCommandError):
            await client.async_set_setting(setting, True)


@pytest.mark.parametrize("status", [grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.PERMISSION_DENIED])
async def test_setting_transport_errors(client, daemon, status):
    daemon.setting_error = status
    with pytest.raises(NordVPNConnectionError, match=status.name):
        await client.async_set_setting(NordVPNSetting.FIREWALL, True)


async def test_setting_deadline_and_cancellation(client, daemon, monkeypatch):
    monkeypatch.setattr(_transport, "_COMMAND_TIMEOUT", 0.02)
    daemon.setting_delay = 60
    with pytest.raises(NordVPNConnectionError, match="DEADLINE_EXCEEDED"):
        await client.async_set_setting(NordVPNSetting.FIREWALL, True)
    await asyncio.wait_for(daemon.cancelled.wait(), 1)
    daemon.cancelled.clear()
    monkeypatch.setattr(_transport, "_COMMAND_TIMEOUT", 90)
    task = asyncio.create_task(client.async_set_setting(NordVPNSetting.FIREWALL, True))
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.wait_for(daemon.cancelled.wait(), 1)


async def test_setting_client_closed(client):
    await client.async_close()
    with pytest.raises(NordVPNConnectionError, match="closed"):
        await client.async_set_setting(NordVPNSetting.FIREWALL, True)


async def test_setting_and_connection_commands_share_lock(hass, entry, client, daemon):
    daemon.setting_delay = 0.01
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    await asyncio.gather(
        coordinator.async_set_setting(NordVPNSetting.POST_QUANTUM, True),
        coordinator.async_set_connected(True),
        coordinator.async_set_setting(NordVPNSetting.POST_QUANTUM, False),
    )
    assert [call for call in daemon.calls if call.startswith("Set") or call == "Connect"] == [
        "Settings",
        "SetPostQuantum",
        "Connect",
        "SetPostQuantum",
    ]
    await coordinator.async_shutdown()


async def test_configured_post_quantum_separate_from_active_tunnel(hass, entry, client, daemon):
    daemon.state = pb.CONNECTED
    daemon.details = {"postQuantum": True}
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    assert coordinator.data.status.post_quantum == "enabled"
    assert coordinator.data.settings.post_quantum is False
    await coordinator.async_shutdown()


async def test_ha_setting_service_and_external_update(hass, daemon, wait_until):
    from homeassistant import config_entries
    from homeassistant.helpers import entity_registry

    result = await hass.config_entries.flow.async_init(
        "nordvpn",
        context={"source": config_entries.SOURCE_USER},
        data={"socket_path": daemon.socket_path},
    )
    await hass.async_block_till_done()
    entry = result["result"]
    registry = entity_registry.async_get(hass)
    switches = {setting: registry.async_get_entity_id("switch", "nordvpn", f"{entry.entry_id}_{setting}") for setting in NordVPNSetting}
    assert all(switches.values())
    for entity_id in switches.values():
        if registry.async_get(entity_id).disabled_by is not None:
            registry.async_update_entity(entity_id, disabled_by=None)
    assert await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    for setting, entity_id in switches.items():
        assert registry.async_get(entity_id).entity_category == EntityCategory.CONFIG
        if setting == NordVPNSetting.ECH:
            assert hass.states.get(entity_id).state == "unavailable"
        elif setting == NordVPNSetting.ANALYTICS_CONSENT:
            assert hass.states.get(entity_id).state == "unknown"
        else:
            assert hass.states.get(entity_id).state in {"on", "off"}
    entity_id = switches[NordVPNSetting.REAL_TIME_PROTECTION]
    await hass.services.async_call("switch", "turn_on", {"entity_id": entity_id}, blocking=True)
    await wait_until(lambda: hass.states.get(entity_id).state == "on")
    daemon.push_setting("real_time_protection", False)
    await wait_until(lambda: hass.states.get(entity_id).state == "off")
    daemon.setting_response = pb.SetRealTimeProtectionResponse(error_code=pb.CONFIG_ERROR)
    with pytest.raises(HomeAssistantError):
        await hass.services.async_call("switch", "turn_on", {"entity_id": entity_id}, blocking=True)
    assert hass.states.get(entity_id).state == "off"
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_analytics_consent_unknown_can_be_denied_and_granted(hass, daemon, wait_until):
    from homeassistant import config_entries

    await hass.config_entries.flow.async_init(
        "nordvpn",
        context={"source": config_entries.SOURCE_USER},
        data={"socket_path": daemon.socket_path},
    )
    await hass.async_block_till_done()
    entity_id = "switch.nordvpn_analytics_consent"
    assert hass.states.get(entity_id).state == "unknown"

    await hass.services.async_call("switch", "turn_off", {"entity_id": entity_id}, blocking=True)
    await wait_until(lambda: hass.states.get(entity_id).state == "off")
    await hass.services.async_call("switch", "turn_on", {"entity_id": entity_id}, blocking=True)
    await wait_until(lambda: hass.states.get(entity_id).state == "on")
    assert daemon.setting_requests == [
        ("SetAnalytics", b""),
        ("SetAnalytics", b"\x08\x01"),
    ]

    daemon.push_setting("analytics_consent", pb.CONSENT_UNDEFINED)
    await wait_until(lambda: hass.states.get(entity_id).state == "unknown")


async def test_ech_switch_uses_configured_protocol_and_setting(hass, entry, client, daemon, wait_until):
    daemon.state = pb.CONNECTED
    daemon.details = {"vpn_protocol": pb.VPN_PROTOCOL_NORDWHISPER, "ech": True}
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    switch = NordVPNSettingSwitch(coordinator, next(item for item in SETTINGS if item.key == NordVPNSetting.ECH))
    assert not switch.available and switch.is_on is None
    assert coordinator.data.status.ech is True

    daemon.push_settings(pb.VPN_PROTOCOL_NORDWHISPER)
    await wait_until(lambda: switch.available)
    assert switch.is_on is False
    daemon.push_setting("ech", True)
    await wait_until(lambda: switch.is_on is True)

    daemon.push_settings(pb.VPN_PROTOCOL_NORDLYNX)
    await wait_until(lambda: not switch.available)
    assert switch.is_on is None and coordinator.data.status.ech is True
    await coordinator.async_shutdown()
