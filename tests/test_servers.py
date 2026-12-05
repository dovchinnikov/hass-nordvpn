# GPLv3; attribution terms: see NOTICE.md.

"""Manual VPN destinations scoped by the official daemon catalog."""

import grpc
import pytest
from homeassistant import config_entries
from homeassistant.exceptions import HomeAssistantError

from custom_components.nordvpn._proto import nordvpn_pb2 as pb
from custom_components.nordvpn._transport import NordVPNConnectionError
from custom_components.nordvpn.select import NordVPNServerSelect


def server(tag, number, *groups):
    return pb.Server(id=number, host_name=f"{tag}.nordvpn.com", server_groups=groups)


def country(code, name, **cities):
    return pb.ServerCountry(
        country_code=code,
        country_name=name,
        cities=[pb.ServerCity(city_name=city, servers=servers) for city, servers in cities.items()],
    )


def catalog(*countries):
    return pb.ServersResponse(servers=pb.ServersMap(servers_by_country=countries))


@pytest.fixture(autouse=True)
def catalog_data(daemon):
    daemon.servers_by_protocol[pb.VPN_PROTOCOL_NORDLYNX] = catalog(
        country(
            "US",
            "United States",
            **{
                "Salt Lake City": [server("us1", 1, pb.STANDARD_VPN_SERVERS)],
                "New York": [server("us2", 2, pb.STANDARD_VPN_SERVERS)],
            },
        ),
        country(
            "NL",
            "Netherlands",
            Amsterdam=[
                server("nl1", 3, pb.DOUBLE_VPN),
                server("nl2", 4, pb.DEDICATED_IP),
            ],
            Rotterdam=[server("nl3", 5, pb.DEDICATED_IP)],
        ),
        country("DE", "Germany", Berlin=[server("de1", 6, pb.ONION_OVER_VPN)]),
    )
    daemon.servers_by_protocol[pb.VPN_PROTOCOL_NORDWHISPER] = catalog(
        country(
            "NL",
            "Netherlands",
            Amsterdam=[server("nl4", 7, pb.STANDARD_VPN_SERVERS, pb.NW_OBFUSCATED)],
        )
    )


async def setup(hass, daemon):
    result = await hass.config_entries.flow.async_init(
        "nordvpn",
        context={"source": config_entries.SOURCE_USER},
        data={"socket_path": daemon.socket_path},
    )
    assert result["type"] == "create_entry"
    await hass.async_block_till_done()
    return result["result"]


async def select(hass, entity, option):
    await hass.services.async_call(
        "select",
        "select_option",
        {"entity_id": f"select.nordvpn_{entity}", "option": option},
        blocking=True,
    )


async def test_catalog_wire_responses(client, daemon):
    daemon.group_names = [
        "Standard_VPN_Servers",
        "Dedicated_Server",
        "Obfuscated",
        "P2P",
    ]
    groups = await client.async_get_groups()
    assert groups == {"standard_vpn_servers", "dedicated_server", "obfuscated"}
    servers = await client.async_get_servers()
    assert [item.tag for item in servers] == ["de1", "nl1", "nl2", "nl3", "us1", "us2"]
    us1 = servers[4]
    assert (us1.server_id, us1.hostname) == (1, "us1.nordvpn.com")
    assert us1.matches_location("United_States", "salt_lake_city")
    daemon.servers_by_protocol[daemon.protocol] = pb.ServersResponse(error=pb.FILTER_SERVERS_ERROR)
    with pytest.raises(NordVPNConnectionError, match="application code 2"):
        await client.async_get_servers()


async def test_server_selector_refreshes_after_daemon_catalog_update(hass, daemon, wait_until):
    entry = await setup(hass, daemon)
    coordinator = entry.runtime_data
    server_entity = "select.nordvpn_server"

    try:
        await wait_until(lambda: coordinator.data.location_catalog is not None)
        await select(hass, "country", "United States")
        await wait_until(lambda: hass.states.get(server_entity).attributes["options"] == ["Automatic", "us1", "us2"])
        await select(hass, "server", "us1")
        subscriptions = daemon.calls.count("SubscribeToStateChanges")
        catalog_reads = daemon.calls.count("GetServers")

        daemon.servers_by_protocol[daemon.protocol] = catalog(
            country(
                "US",
                "United States",
                **{
                    "Salt Lake City": [
                        server("us1", 1, pb.STANDARD_VPN_SERVERS),
                        server("us3", 8, pb.STANDARD_VPN_SERVERS),
                    ],
                },
            ),
        )
        daemon.publish(pb.AppState(update_event=pb.SERVERS_LIST_UPDATE))

        await wait_until(lambda: hass.states.get(server_entity).attributes["options"] == ["Automatic", "us1", "us3"])
        assert hass.states.get(server_entity).state == "us1"
        assert entry.runtime_data is coordinator
        assert daemon.calls.count("SubscribeToStateChanges") == subscriptions
        assert daemon.calls.count("GetServers") == catalog_reads + 1
        assert not daemon.connect_requests
    finally:
        await hass.config_entries.async_unload(entry.entry_id)


async def test_server_reconnects_to_saved_tag_after_reload_and_external_changes(hass, daemon, wait_until):
    entry = await setup(hass, daemon)
    server_entity = "select.nordvpn_server"
    await wait_until(lambda: hass.states.get(server_entity).state == "Automatic")
    assert hass.states.get(server_entity).attributes["options"] == ["Automatic"]
    await select(hass, "country", "United States")
    await wait_until(lambda: hass.states.get("select.nordvpn_city").state == "Automatic")
    assert hass.states.get(server_entity).attributes["options"] == [
        "Automatic",
        "us1",
        "us2",
    ]
    await select(hass, "city", "Salt Lake City")
    assert hass.states.get(server_entity).attributes["options"] == ["Automatic", "us1"]
    await select(hass, "server", "us1")
    assert daemon.connect_requests == []

    switch = {"entity_id": "switch.nordvpn_connection"}
    await hass.services.async_call("switch", "turn_on", switch, blocking=True)
    assert daemon.connect_requests == ["us1"]
    assert hass.states.get(switch["entity_id"]).state == "off"
    daemon.details["hostname"] = "us2.nordvpn.com"
    daemon.push_state(pb.CONNECTED)
    await wait_until(lambda: hass.states.get(switch["entity_id"]).state == "on")
    assert hass.states.get(server_entity).state == "us1"

    assert await hass.config_entries.async_reload(entry.entry_id)
    await wait_until(lambda: hass.states.get(server_entity).state == "us1")
    assert dict(entry.options) == {
        "country": "United_States",
        "city": "Salt_Lake_City",
        "server": "us1",
    }
    assert daemon.connect_requests == ["us1"]
    await hass.services.async_call("switch", "turn_off", switch, blocking=True)
    daemon.push_state(pb.DISCONNECTED)
    await wait_until(lambda: hass.states.get(switch["entity_id"]).state == "off")
    await hass.services.async_call("switch", "turn_on", switch, blocking=True)
    daemon.push_state(pb.PAUSED)
    await wait_until(lambda: entry.runtime_data.data.status.state == "paused")
    await entry.runtime_data.async_toggle_pause()
    assert daemon.connect_requests == ["us1", "us1", "us1"]
    assert daemon.connect_groups == ["", "", ""]
    await hass.config_entries.async_unload(entry.entry_id)


async def test_live_specialty_and_exact_changes_use_existing_connection_stream(hass, daemon, wait_until):
    daemon.state = pb.CONNECTED
    entry = await setup(hass, daemon)
    coordinator = entry.runtime_data
    specialty = NordVPNServerSelect(coordinator, specialty=True)
    server_select = NordVPNServerSelect(coordinator, specialty=False)
    await wait_until(lambda: "double_vpn" in specialty.options)
    await wait_until(lambda: coordinator.data.locations is not None)
    assert specialty.options == ["automatic", "double_vpn", "onion_over_vpn"]
    await select(hass, "country", "Netherlands")
    assert specialty.options == ["automatic", "double_vpn"]
    await wait_until(lambda: hass.states.get("select.nordvpn_city").state == "Automatic")
    await select(hass, "city", "Amsterdam")

    daemon.connect_codes = [2000]
    with pytest.raises(HomeAssistantError):
        await specialty.async_select_option("double_vpn")
    assert specialty.current_option == "automatic"
    daemon.connect_codes = [1001, 1002]
    await select(hass, "specialty_server", "double_vpn")
    assert specialty.current_option == "double_vpn"
    assert server_select.options == ["Automatic", "nl1"]
    await select(hass, "server", "nl1")
    assert daemon.connect_requests[-3:] == [
        "Netherlands Amsterdam",
        "Netherlands Amsterdam",
        "nl1",
    ]
    assert daemon.connect_groups[-3:] == ["double_vpn", "double_vpn", "double_vpn"]
    assert "Disconnect" not in daemon.calls
    assert coordinator.data.status.state == "connected"

    with pytest.raises(HomeAssistantError):
        await coordinator.async_select_location("Germany", city=False)
    assert server_select.current_option == "nl1"
    await select(hass, "specialty_server", "automatic")
    assert server_select.current_option == "Automatic"
    assert daemon.connect_requests[-1] == "Netherlands Amsterdam"
    assert daemon.connect_groups[-1] == ""
    await hass.config_entries.async_unload(entry.entry_id)


async def test_dedicated_ip_uses_only_existing_assignments(hass, daemon, wait_until):
    daemon.account_details.update(
        dedicated_ip_status=1000,
        dedicated_ip_services=[pb.DedicatedIPService(server_ids=[4, 999])],
    )
    entry = await setup(hass, daemon)
    coordinator = entry.runtime_data
    specialty = NordVPNServerSelect(coordinator, specialty=True)
    server_select = NordVPNServerSelect(coordinator, specialty=False)
    await wait_until(lambda: "dedicated_ip" in specialty.options)
    assert "dedicated_ip_server_ids" not in coordinator.data.account.attributes()
    await select(hass, "country", "Germany")
    await select(hass, "specialty_server", "dedicated_ip")
    assert server_select.options == ["Automatic", "nl2"]
    assert daemon.connect_requests == []
    await coordinator.async_set_connected(True)
    await select(hass, "server", "nl2")
    await coordinator.async_set_connected(True)
    assert daemon.connect_requests == ["", "nl2"]
    assert daemon.connect_groups == ["dedicated_ip", ""]

    daemon.push_login(False)
    await wait_until(lambda: "dedicated_ip" not in specialty.options)
    assert specialty.current_option is server_select.current_option is None
    with pytest.raises(HomeAssistantError):
        await coordinator.async_set_connected(True)
    assert daemon.connect_requests == ["", "nl2"]
    await select(hass, "server", "Automatic")
    assert coordinator.data.selected_group == "dedicated_ip"
    await select(hass, "specialty_server", "automatic")
    assert dict(entry.options) == {"country": "Germany"}
    await hass.config_entries.async_unload(entry.entry_id)


async def test_dedicated_server_requires_entitlement_feature_and_compatible_settings(hass, daemon, wait_until):
    daemon.group_names = ["Dedicated_Server"]
    entry = await setup(hass, daemon)
    coordinator = entry.runtime_data
    specialty = NordVPNServerSelect(coordinator, specialty=True)
    await wait_until(lambda: coordinator.data.account is not None and specialty.available)
    assert "dedicated_server" not in specialty.options
    daemon.account_details["dedicated_server_status"] = 1000
    daemon.push_account()
    await wait_until(lambda: "dedicated_server" in specialty.options)
    await select(hass, "country", "United States")
    await select(hass, "specialty_server", "dedicated_server")
    await coordinator.async_set_connected(True)
    assert daemon.connect_requests == [""]
    assert daemon.connect_groups == ["dedicated_server"]

    daemon.push_setting("postquantum_vpn", True)
    await wait_until(lambda: "dedicated_server" not in specialty.options)
    assert specialty.current_option is None
    with pytest.raises(HomeAssistantError):
        await coordinator.async_set_connected(True)
    await select(hass, "specialty_server", "automatic")
    await coordinator.async_set_connected(True)
    assert daemon.connect_requests == ["", "United_States"]
    assert daemon.connect_groups == ["dedicated_server", ""]
    await hass.config_entries.async_unload(entry.entry_id)


async def test_protocol_change_discards_stale_server_catalog_without_delaying_push(hass, daemon, wait_until):
    daemon.servers_delay = 0.1
    entry = await setup(hass, daemon)
    coordinator = entry.runtime_data
    specialty = NordVPNServerSelect(coordinator, specialty=True)
    await wait_until(lambda: "GetServers" in daemon.calls)
    daemon.push_settings(pb.VPN_PROTOCOL_NORDWHISPER)
    daemon.push_state(pb.PAUSED)
    await wait_until(lambda: coordinator.data.status.state == "paused")
    assert coordinator.data.server_catalog is None
    await wait_until(lambda: specialty.available)
    assert specialty.options == ["automatic", "obfuscated"]
    assert daemon.calls.count("GetServers") == 2
    await select(hass, "specialty_server", "obfuscated")
    assert daemon.connect_requests == []
    await coordinator.async_toggle_pause()
    assert daemon.connect_requests == [""]
    assert daemon.connect_groups == ["obfuscated"]
    await hass.config_entries.async_unload(entry.entry_id)


async def test_failed_server_read_leaves_geography_and_stale_server_can_be_cleared(hass, daemon, wait_until):
    entry = await setup(hass, daemon)
    await wait_until(lambda: entry.runtime_data.data.server_catalog is not None)
    await select(hass, "country", "Netherlands")
    await select(hass, "server", "nl1")
    daemon.servers_error = grpc.StatusCode.UNAVAILABLE
    assert await hass.config_entries.async_reload(entry.entry_id)
    await wait_until(lambda: entry.runtime_data.data.server_catalog is not None)
    coordinator = entry.runtime_data
    server_select = NordVPNServerSelect(coordinator, specialty=False)
    assert server_select.available and server_select.current_option is None
    with pytest.raises(HomeAssistantError):
        await coordinator.async_set_connected(True)
    await select(hass, "server", "Automatic")
    assert await hass.config_entries.async_unload(entry.entry_id)
    assert dict(entry.options) == {"country": "Netherlands"}
    assert daemon.connect_requests == []
