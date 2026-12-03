# GPLv3; attribution terms: see NOTICE.md.

"""Auto-connect destination settings use daemon snapshots and push updates."""

import asyncio

import pytest
from homeassistant import config_entries
from homeassistant.const import STATE_UNAVAILABLE
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import entity_registry
from homeassistant.helpers.entity import EntityCategory

from custom_components.nordvpn._daemon_models import NordVPNSetting, NordVPNSettings
from custom_components.nordvpn._proto import nordvpn_pb2 as pb
from custom_components.nordvpn.coordinator import NordVPNCoordinator
from custom_components.nordvpn.select import NordVPNAutoConnectSelect


def test_auto_connect_settings_wire_fields():
    settings = NordVPNSettings.from_proto(pb.Settings.FromString(b"\x22\x19\x08\x01\x12\x07Germany\x1a\x06Berlin\x20\x01\x2a\x02DE"))
    assert settings.auto_connect is True
    assert settings.auto_connect_country == "Germany"
    assert settings.auto_connect_city == "Berlin"
    assert settings.auto_connect_country_code == "DE"
    assert settings.auto_connect_group_tag == "double_vpn"


async def test_auto_connect_entities_follow_daemon_with_independent_cities(hass, daemon, wait_until):
    daemon.state = pb.CONNECTED
    daemon.details = {"country": "Germany", "city": "Berlin"}
    daemon.setting_values["auto_connect"] = True
    daemon.auto_connect_destination = {
        "country": "United States",
        "country_code": "US",
        "city": "Salt Lake City",
        "server_group": pb.STANDARD_VPN_SERVERS,
    }
    result = await hass.config_entries.flow.async_init(
        "nordvpn",
        context={"source": config_entries.SOURCE_USER},
        data={"socket_path": daemon.socket_path},
    )
    await hass.async_block_till_done()
    entry = result["result"]
    country = "select.nordvpn_auto_connect_country"
    city = "select.nordvpn_auto_connect_city"
    group = "select.nordvpn_auto_connect_group"
    switch = "switch.nordvpn_auto_connect"
    registry = entity_registry.async_get(hass)
    for entity_id in (country, city, group, switch):
        entity = registry.async_get(entity_id)
        assert entity.entity_category is EntityCategory.CONFIG
        assert entity.disabled_by is entity_registry.RegistryEntryDisabler.INTEGRATION
        registry.async_update_entity(entity_id, disabled_by=None)
    assert await hass.config_entries.async_reload(entry.entry_id)
    await wait_until(lambda: hass.states.get(city).state == "Salt Lake City")
    assert hass.states.get(country).state == "United States"
    assert hass.states.get(group).state == "standard_vpn_servers"

    # Give the manual selector its own country while leaving the active tunnel alone.
    daemon.state = pb.DISCONNECTED
    daemon.publish(pb.AppState(connection_status=pb.StatusResponse(state=pb.DISCONNECTED)))
    await wait_until(lambda: hass.states.get("switch.nordvpn_connection").state == "off")
    await hass.services.async_call(
        "select",
        "select_option",
        {"entity_id": "select.nordvpn_country", "option": "Netherlands"},
        blocking=True,
    )
    await wait_until(lambda: "Amsterdam" in hass.states.get("select.nordvpn_city").attributes["options"])
    assert hass.states.get(city).attributes["options"] == [
        "Automatic",
        "New York",
        "Salt Lake City",
    ]
    assert entry.options["country"] == "Netherlands"

    daemon.auto_connect_destination = {
        "country": "Germany",
        "country_code": "DE",
        "city": "Frankfurt",
        "server_group": pb.DOUBLE_VPN,
    }
    daemon.push_settings(daemon.protocol)
    await wait_until(lambda: hass.states.get(city).state == "Frankfurt")
    assert hass.states.get(country).state == "Germany"
    assert hass.states.get(group).state == "double_vpn"
    assert hass.states.get("select.nordvpn_country").state == "Netherlands"

    await hass.services.async_call("switch", "turn_on", {"entity_id": switch}, blocking=True)
    assert daemon.setting_requests == []
    await hass.services.async_call("switch", "turn_off", {"entity_id": switch}, blocking=True)
    await wait_until(lambda: hass.states.get(group).state == STATE_UNAVAILABLE)
    assert hass.states.get(country).state == hass.states.get(city).state == STATE_UNAVAILABLE
    assert daemon.auto_connect_destination == {}
    await hass.services.async_call("switch", "turn_on", {"entity_id": switch}, blocking=True)
    await wait_until(lambda: hass.states.get(group).state == "automatic")
    assert hass.states.get(country).state == hass.states.get(city).state == "Automatic"
    assert not daemon.connect_requests and "Disconnect" not in daemon.calls


async def test_rapid_auto_connect_edits_preserve_latest_daemon_target(hass, entry, client, daemon, wait_until):
    daemon.state = pb.CONNECTED
    daemon.setting_values["auto_connect"] = True
    daemon.auto_connect_destination = {
        "country": "Germany",
        "city": "Berlin",
        "country_code": "DE",
        "server_group": pb.STANDARD_VPN_SERVERS,
    }
    daemon.auto_connect_push = False
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    await wait_until(lambda: coordinator.data.locations is not None)
    country = NordVPNAutoConnectSelect(coordinator, "country", icon="mdi:earth")
    city = NordVPNAutoConnectSelect(coordinator, "city", icon="mdi:city")
    await asyncio.gather(
        country.async_select_option("United States"),
        city.async_select_option("Salt Lake City"),
        coordinator.async_set_setting(NordVPNSetting.AUTO_CONNECT, True),
    )
    assert daemon.setting_requests == [
        (
            "SetAutoConnect",
            b"\x08\x01\x12\x0dUnited_States\x1a\x14standard_vpn_servers",
        ),
        (
            "SetAutoConnect",
            b"\x08\x01\x12\x11us Salt_Lake_City\x1a\x14standard_vpn_servers",
        ),
    ]
    assert country.current_option == "Germany"
    daemon.push_settings(daemon.protocol)
    await wait_until(lambda: city.current_option == "Salt Lake City")
    group = NordVPNAutoConnectSelect(coordinator, "group", icon="mdi:server-security")
    await group.async_select_option("automatic")
    assert daemon.setting_requests[-1] == (
        "SetAutoConnect",
        b"\x08\x01\x12\x11us salt_lake_city",
    )
    assert group.current_option == "standard_vpn_servers"
    daemon.push_settings(daemon.protocol)
    await wait_until(lambda: group.current_option == "automatic")
    assert country.current_option == "United States" and city.current_option == "Salt Lake City"
    assert not daemon.connect_requests and "Disconnect" not in daemon.calls
    await coordinator.async_shutdown()


async def test_auto_connect_commands_respect_disable_and_rejection(hass, entry, client, daemon, wait_until):
    daemon.setting_values["auto_connect"] = True
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    country = NordVPNAutoConnectSelect(coordinator, "country", icon="mdi:earth")
    await wait_until(lambda: country.available)
    daemon.setting_response = pb.Payload(type=3004)
    with pytest.raises(HomeAssistantError) as error:
        await country.async_select_option("Germany")
    assert "Unable to save the auto-connect destination" in error.value.translation_placeholders["error"]
    assert country.current_option == "Automatic"
    previous_requests = list(daemon.setting_requests)

    # A CLI disable committed before its push must also prevent destination edits.
    daemon.setting_values["auto_connect"] = False
    with pytest.raises(HomeAssistantError) as error:
        await country.async_select_option("Germany")
    assert "Turn on Auto-connect" in error.value.translation_placeholders["error"]
    assert daemon.setting_requests == previous_requests
    daemon.push_settings(daemon.protocol)
    await wait_until(lambda: not country.available)
    await coordinator.async_shutdown()
