# GPLv3; attribution terms: see NOTICE.md.

"""Exercise discovery actions and the Automatic preview through HA and gRPC."""

import asyncio

import grpc
import pytest
import voluptuous as vol
from homeassistant import config_entries
from homeassistant.const import ATTR_CONFIG_ENTRY_ID
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError
from homeassistant.helpers.service import async_get_all_descriptions

from custom_components.nordvpn._daemon_models import NordVPNServerGroup
from custom_components.nordvpn._proto import nordvpn_pb2 as pb
from custom_components.nordvpn.const import DOMAIN

COUNTRY = "select.nordvpn_country"

CONNECT = "connect"

RECOMMENDED = "get_recommended_location"

RECENT = "get_recent_destinations"

SERVERS = "get_servers"


@pytest.fixture
async def discovery_entry(hass, daemon):
    catalog(daemon)
    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": config_entries.SOURCE_USER},
        data={"socket_path": daemon.socket_path},
    )
    entry = result["result"]
    try:
        yield entry
    finally:
        if entry.state == config_entries.ConfigEntryState.LOADED:
            assert await hass.config_entries.async_unload(entry.entry_id)


async def lookup(hass, entry, action, **data):
    return await hass.services.async_call(
        DOMAIN,
        action,
        {ATTR_CONFIG_ENTRY_ID: entry.entry_id, **data},
        blocking=True,
        return_response=True,
    )


async def select(hass, entity_id, option):
    await hass.services.async_call(
        "select",
        "select_option",
        {"entity_id": entity_id, "option": option},
        blocking=True,
    )


def catalog(daemon):
    daemon.servers_by_protocol[pb.VPN_PROTOCOL_NORDLYNX] = pb.ServersResponse(
        servers=pb.ServersMap(
            servers_by_country=[
                pb.ServerCountry(
                    country_code="NL",
                    country_name="Netherlands",
                    cities=[
                        pb.ServerCity(
                            city_name="Amsterdam",
                            servers=[
                                pb.Server(
                                    id=1,
                                    host_name="nl123.nordvpn.com",
                                    server_groups=[pb.DOUBLE_VPN],
                                ),
                                pb.Server(
                                    id=2,
                                    host_name="nl124.nordvpn.com",
                                    server_groups=[pb.DEDICATED_IP],
                                ),
                                pb.Server(
                                    id=3,
                                    host_name="nl125.nordvpn.com",
                                    server_groups=[pb.STANDARD_VPN_SERVERS],
                                ),
                            ],
                        ),
                    ],
                ),
            ]
        )
    )


async def test_lookup_reads_and_previews_recommendation(hass, discovery_entry, daemon, wait_until):
    location = pb.RecommendedServerLocation(country_name="Netherlands", country_code="NL", city_name="Amsterdam")
    daemon.recommended_by_protocol[pb.VPN_PROTOCOL_NORDLYNX] = location
    # The action asks the daemon directly, so changing the fixture also covers a
    # fresh lookup if HA's startup preview ran first.
    result = await lookup(hass, discovery_entry, RECOMMENDED)
    assert result == {
        "location": {
            "country": "Netherlands",
            "country_code": "NL",
            "city": "Amsterdam",
        },
    }
    await wait_until(lambda: hass.states.get(COUNTRY).state == "Automatic")
    description = hass.states.get(COUNTRY).attributes["description"]
    await select(hass, COUNTRY, "Germany")
    assert "recommended_city" not in hass.states.get(COUNTRY).attributes
    assert hass.states.get(COUNTRY).attributes["description"] == description
    await select(hass, COUNTRY, "Automatic")
    await wait_until(lambda: hass.states.get(COUNTRY).attributes.get("recommended_city") == "Amsterdam")
    attributes = hass.states.get(COUNTRY).attributes
    assert attributes["description"] == description
    assert attributes["recommended_country"] == "Netherlands"
    assert attributes["recommended_country_code"] == "NL"
    assert "recommended_city" not in hass.states.get("select.nordvpn_city").attributes
    assert not discovery_entry.options
    assert not daemon.connect_requests


async def test_specialty_in_automatic_country_hides_global_preview(hass, daemon, wait_until):
    catalog(daemon)
    daemon.recommended_by_protocol[pb.VPN_PROTOCOL_NORDLYNX] = pb.RecommendedServerLocation(
        country_name="Netherlands", country_code="NL", city_name="Amsterdam"
    )
    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": config_entries.SOURCE_USER},
        data={"socket_path": daemon.socket_path},
    )
    try:
        await wait_until(
            lambda: (
                hass.states.get(COUNTRY).attributes.get("recommended_city") == "Amsterdam"
                and "double_vpn" in hass.states.get("select.nordvpn_specialty_server").attributes["options"]
            )
        )
        await select(hass, "select.nordvpn_specialty_server", "double_vpn")
        assert hass.states.get(COUNTRY).state == "Automatic"
        assert "recommended_city" not in hass.states.get(COUNTRY).attributes
        assert not daemon.connect_requests
    finally:
        assert await hass.config_entries.async_unload(result["result"].entry_id)


async def test_slow_preview_drops_old_protocol_and_keeps_country_usable(hass, daemon, wait_until):
    daemon.recommended_release = release = asyncio.Event()
    daemon.recommended_by_protocol = {
        pb.VPN_PROTOCOL_NORDLYNX: pb.RecommendedServerLocation(country_name="Netherlands", city_name="Amsterdam"),
        pb.VPN_PROTOCOL_OPENVPN_TCP: pb.RecommendedServerLocation(country_name="Germany", city_name="Berlin"),
    }
    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": config_entries.SOURCE_USER},
        data={"socket_path": daemon.socket_path},
    )
    try:
        await wait_until(lambda: "RecommendedServer" in daemon.calls)
        await wait_until(lambda: hass.states.get(COUNTRY).state == "Automatic")
        observed = []
        instance = result["result"].runtime_data
        remove_listener = instance.async_add_listener(lambda: observed.append(instance.data.recommended_location))
        try:
            daemon.push_settings(pb.VPN_PROTOCOL_OPENVPN_TCP)
            await wait_until(lambda: instance.data.settings.protocol == "OpenVPN (TCP)")
            release.set()
            await wait_until(lambda: hass.states.get(COUNTRY).attributes.get("recommended_city") == "Berlin")
            assert {location.city for location in observed if location is not None} == {"Berlin"}
        finally:
            remove_listener()
    finally:
        assert await hass.config_entries.async_unload(result["result"].entry_id)


async def test_lookup_catalog_and_recent_destinations(hass, discovery_entry, daemon, wait_until):
    instance = discovery_entry.runtime_data
    await wait_until(lambda: instance.data.location_catalog is not None and instance.data.server_catalog is not None)
    offered = await lookup(hass, discovery_entry, SERVERS, country="nl", city="amsterdam")
    assert offered["protocol"] == "NordLynx"
    assert offered["specialty_groups"] == ["double_vpn"]
    assert [server["server"] for server in offered["servers"]] == ["nl123", "nl125"]
    double_vpn = await lookup(hass, discovery_entry, SERVERS, group="double_vpn")
    assert [server["hostname"] for server in double_vpn["servers"]] == [
        "nl123.nordvpn.com",
    ]

    daemon.recent_destinations = [
        pb.RecentConnectionModel(
            connection_type=pb.SPECIFIC_SERVER,
            specific_server="mesh-peer.nord",
        ),
        pb.RecentConnectionModel(
            connection_type=pb.SPECIFIC_SERVER_WITH_GROUP,
            group=pb.DOUBLE_VPN,
            country="Netherlands",
            country_code="NL",
            city="Amsterdam",
        ),
        pb.RecentConnectionModel(connection_type=pb.GROUP, group=pb.DEDICATED_IP),
        pb.RecentConnectionModel(connection_type=pb.CITY, country="Germany"),
        pb.RecentConnectionModel(connection_type=pb.RECOMMENDED, country="Germany"),
        pb.RecentConnectionModel(
            connection_type=pb.SPECIFIC_SERVER,
            specific_server="nl125",
            specific_server_name="Netherlands #125",
        ),
        pb.RecentConnectionModel(connection_type=pb.COUNTRY, country="Germany"),
    ]
    result = await lookup(hass, discovery_entry, RECENT, limit=2)
    assert result == {
        "destinations": [
            {
                "type": "city_with_group",
                "country": "Netherlands",
                "city": "Amsterdam",
                "country_code": "NL",
                "group": "double_vpn",
                "country_option": "Netherlands",
                "city_option": "Amsterdam",
            },
            {
                "type": "server",
                "server": "nl125",
                "server_name": "Netherlands #125",
                "country_option": "Netherlands",
            },
        ],
    }
    recent = await lookup(hass, discovery_entry, RECENT)
    assert recent["destinations"][-1] == {
        "type": "country",
        "country": "Germany",
        "country_option": "Germany",
    }
    assert not daemon.connect_requests
    assert not daemon.setting_requests


async def test_recent_groups_wait_for_current_server_catalog(hass, discovery_entry, daemon, wait_until, monkeypatch):
    instance = discovery_entry.runtime_data
    await wait_until(lambda: instance.data.server_catalog is not None)
    protocol = pb.VPN_PROTOCOL_OPENVPN_TCP
    daemon.servers_by_protocol[protocol] = daemon.servers_by_protocol[daemon.protocol]
    read_servers = instance.client.async_get_servers
    release = asyncio.Event()

    async def read_after_release():
        await release.wait()
        return await read_servers()

    monkeypatch.setattr(instance.client, "async_get_servers", read_after_release)
    daemon.recent_destinations = [
        pb.RecentConnectionModel(
            connection_type=pb.COUNTRY_WITH_GROUP,
            country="Netherlands",
            group=pb.DOUBLE_VPN,
        ),
        pb.RecentConnectionModel(connection_type=pb.GROUP, group=pb.DEDICATED_IP),
        pb.RecentConnectionModel(connection_type=pb.CITY, country="Germany", city="Berlin"),
    ]

    daemon.push_settings(protocol)
    await wait_until(lambda: instance.data.settings.protocol == "OpenVPN (TCP)" and instance.data.location_catalog is not None)
    assert instance.data.server_catalog is None
    public_city = {
        "type": "city",
        "country": "Germany",
        "city": "Berlin",
        "country_option": "Germany",
        "city_option": "Berlin",
    }
    assert await lookup(hass, discovery_entry, RECENT) == {
        "destinations": [public_city],
    }

    release.set()
    await wait_until(lambda: instance.data.server_catalog is not None)
    assert await lookup(hass, discovery_entry, RECENT) == {
        "destinations": [
            {
                "type": "country_with_group",
                "country": "Netherlands",
                "group": "double_vpn",
                "country_option": "Netherlands",
            },
        ],
    }


async def test_recent_cities_use_current_servers_until_cities_are_cached(hass, discovery_entry, daemon, wait_until):
    instance = discovery_entry.runtime_data
    await wait_until(lambda: instance.data.location_catalog is not None and instance.data.server_catalog is not None)
    daemon.recent_destinations = [
        pb.RecentConnectionModel(connection_type=pb.CITY, country="Netherlands", city="Amsterdam"),
    ]
    assert await lookup(hass, discovery_entry, RECENT) == {
        "destinations": [
            {
                "type": "city",
                "country": "Netherlands",
                "city": "Amsterdam",
                "country_option": "Netherlands",
                "city_option": "Amsterdam",
            },
        ],
    }

    protocol = pb.VPN_PROTOCOL_OPENVPN_TCP
    servers = pb.ServersResponse()
    servers.CopyFrom(daemon.servers_by_protocol[daemon.protocol])
    servers.servers.servers_by_country[0].cities[0].city_name = "Rotterdam"
    daemon.servers_by_protocol[protocol] = servers
    daemon.city_names["Netherlands"] = ["Rotterdam"]
    daemon.recent_destinations.append(
        pb.RecentConnectionModel(
            connection_type=pb.CITY,
            country="Netherlands",
            country_code="nl",
            city="rotterdam",
        )
    )
    daemon.push_settings(protocol)
    await wait_until(
        lambda: (
            instance.data.settings.protocol == "OpenVPN (TCP)"
            and instance.data.server_catalog is not None
            and instance.data.location_catalog is not None
        )
    )
    assert not instance.data.location_catalog.city_lists
    result = {
        "destinations": [
            {
                "type": "city",
                "country": "Netherlands",
                "country_code": "nl",
                "city": "rotterdam",
                "country_option": "Netherlands",
                "city_option": "Rotterdam",
            },
        ],
    }
    assert await lookup(hass, discovery_entry, RECENT) == result

    await select(hass, COUNTRY, "Netherlands")
    await wait_until(lambda: "Netherlands" in instance.data.location_catalog.city_lists)
    assert await lookup(hass, discovery_entry, RECENT) == result


async def test_recent_lookup_discards_city_options_from_previous_protocol(hass, discovery_entry, daemon, wait_until, monkeypatch):
    instance = discovery_entry.runtime_data
    await wait_until(lambda: instance.data.location_catalog is not None and instance.data.server_catalog is not None)
    daemon.recent_destinations = [
        pb.RecentConnectionModel(connection_type=pb.CITY, country="Netherlands", city="Amsterdam"),
    ]
    protocol = pb.VPN_PROTOCOL_OPENVPN_TCP
    daemon.servers_by_protocol[protocol] = daemon.servers_by_protocol[daemon.protocol]
    cities_read = asyncio.Event()
    release = asyncio.Event()
    read_cities = instance.client.async_get_cities

    async def hold_cities(country):
        cities = await read_cities(country)
        cities_read.set()
        await release.wait()
        return cities

    monkeypatch.setattr(instance.client, "async_get_cities", hold_cities)
    async with asyncio.TaskGroup() as tasks:
        pending = tasks.create_task(lookup(hass, discovery_entry, RECENT))
        try:
            await wait_until(cities_read.is_set)
            daemon.city_names["Netherlands"] = ["AMSTERDAM"]
            daemon.push_settings(protocol)
            await wait_until(
                lambda: (
                    instance.data.settings.protocol == "OpenVPN (TCP)"
                    and instance.data.location_catalog is not None
                    and instance.data.server_catalog is not None
                )
            )
        finally:
            release.set()

    destination = {
        "type": "city",
        "country": "Netherlands",
        "city": "Amsterdam",
        "country_option": "Netherlands",
    }
    assert pending.result() == {"destinations": [destination]}
    assert await lookup(hass, discovery_entry, RECENT) == {
        "destinations": [{**destination, "city_option": "AMSTERDAM"}],
    }


async def test_lookup_replays_only_assigned_dedicated_ip_servers(hass, discovery_entry, daemon, wait_until):
    daemon.account_details.update(
        dedicated_ip_status=1000,
        dedicated_ip_services=[pb.DedicatedIPService(server_ids=[2])],
    )
    daemon.push_account()
    instance = discovery_entry.runtime_data
    await wait_until(lambda: bool(instance.data.dedicated_ip_servers))
    daemon.recent_destinations = [
        pb.RecentConnectionModel(
            connection_type=pb.SPECIFIC_SERVER,
            specific_server="nl124",
            specific_server_name="Netherlands #124",
            country="Netherlands",
            country_code="NL",
            city="Amsterdam",
        ),
        pb.RecentConnectionModel(connection_type=pb.SPECIFIC_SERVER, specific_server="nl125"),
    ]
    assigned = {
        "type": "server_with_group",
        "server": "nl124",
        "server_name": "Netherlands #124",
        "country": "Netherlands",
        "country_code": "NL",
        "city": "Amsterdam",
        "group": "dedicated_ip",
    }
    await wait_until(lambda: instance.data.location_catalog is not None)
    ordinary = {
        "type": "server",
        "server": "nl125",
        "country_option": "Netherlands",
    }
    result = await lookup(hass, discovery_entry, RECENT)
    assert result == {"destinations": [assigned, ordinary]}
    assert not daemon.connect_requests

    destination = result["destinations"][0]
    await select(hass, "select.nordvpn_specialty_server", destination["group"])
    await select(hass, "select.nordvpn_server", destination["server"])
    await hass.services.async_call(
        "switch",
        "turn_on",
        {"entity_id": "switch.nordvpn_connection"},
        blocking=True,
    )
    assert daemon.connect_requests == ["nl124"]
    assert daemon.connect_groups == [""]

    daemon.account_details["dedicated_ip_services"] = [pb.DedicatedIPService()]
    daemon.push_account()
    await wait_until(lambda: instance.data.account is not None and not instance.data.account.dedicated_ip_server_ids)
    assert await lookup(hass, discovery_entry, RECENT, limit=1) == {
        "destinations": [ordinary],
    }


async def test_discovery_actions_empty_errors_and_native_target_validation(hass, discovery_entry, daemon, wait_until):
    assert await lookup(hass, discovery_entry, RECOMMENDED) == {"location": None}
    assert await lookup(hass, discovery_entry, RECENT) == {"destinations": []}
    await wait_until(lambda: hass.states.get(COUNTRY).state == "Automatic")
    assert "recommended_city" not in hass.states.get(COUNTRY).attributes
    daemon.recent_error = grpc.StatusCode.UNIMPLEMENTED
    with pytest.raises(HomeAssistantError, match="UNIMPLEMENTED"):
        await lookup(hass, discovery_entry, RECENT)
    with pytest.raises(vol.Invalid):
        await lookup(hass, discovery_entry, RECENT, limit=0)
    descriptions = await async_get_all_descriptions(hass)
    for action in (RECOMMENDED, RECENT, SERVERS):
        field = descriptions[DOMAIN][action]["fields"][ATTR_CONFIG_ENTRY_ID]
        assert field["selector"]["config_entry"]["integration"] == DOMAIN
        with pytest.raises(ServiceValidationError):
            await lookup(hass, discovery_entry, action, config_entry_id="unknown")
    assert await hass.config_entries.async_unload(discovery_entry.entry_id)
    with pytest.raises(ServiceValidationError):
        await lookup(hass, discovery_entry, RECOMMENDED)


async def test_connect_uses_cli_destinations_without_saving_them(hass, discovery_entry, daemon, wait_until):
    await wait_until(lambda: hass.states.get(COUNTRY).state == "Automatic")
    await select(hass, COUNTRY, "Germany")
    saved_options = dict(discovery_entry.options)
    target = {ATTR_CONFIG_ENTRY_ID: discovery_entry.entry_id}
    for data, tag, group in (
        ({}, "", ""),
        ({"country": "United States"}, "united_states", ""),
        ({"country": "UK"}, "uk", ""),
        ({"city": "New York"}, "new_york", ""),
        ({"destination": "Hungary Budapest"}, "hungary budapest", ""),
        ({"server": "NL125"}, "nl125", ""),
        ({"destination": "Onion_Over_VPN"}, "onion_over_vpn", ""),
        ({"group": "Standard VPN Servers"}, "", "standard vpn servers"),
        ({"country": "NL", "city": "Amsterdam", "group": "DOUBLE_VPN"}, "nl amsterdam", "double_vpn"),
        ({"country": "US", "city": "New York", "server": "NL124", "group": "Dedicated_IP"}, "nl124", "dedicated_ip"),
    ):
        await hass.services.async_call(DOMAIN, CONNECT, {**target, **data}, blocking=True)
        assert daemon.connect_requests[-1] == tag
        assert daemon.connect_groups[-1] == group
    assert discovery_entry.options == saved_options
    assert hass.states.get(COUNTRY).state == "Germany"
    assert not daemon.setting_requests

    descriptions = await async_get_all_descriptions(hass)
    fields = descriptions[DOMAIN][CONNECT]["fields"]
    assert fields[ATTR_CONFIG_ENTRY_ID]["selector"]["config_entry"]["integration"] == DOMAIN
    assert set(fields) == {ATTR_CONFIG_ENTRY_ID, "country", "city", "server", "group"}
    assert all(fields[field]["selector"]["select"]["custom_value"] for field in ("country", "city", "server"))
    group_selector = fields["group"]["selector"]["select"]
    assert group_selector["custom_value"] is True
    assert set(group_selector["options"]) == set(NordVPNServerGroup)


async def test_connect_selectors_follow_catalog_refresh_and_unload(hass, discovery_entry, daemon, wait_until):
    instance = discovery_entry.runtime_data
    await wait_until(lambda: instance.data.location_catalog is not None and instance.data.server_catalog is not None)

    async def options():
        descriptions = await async_get_all_descriptions(hass)
        fields = descriptions[DOMAIN][CONNECT]["fields"]
        return {field: fields[field]["selector"]["select"]["options"] for field in ("country", "city", "server")}

    assert await options() == {
        "country": ["Germany", "Netherlands", "United States"],
        "city": ["Amsterdam"],
        "server": [
            {"value": "nl123", "label": "nl123 (Amsterdam, Netherlands)"},
            {"value": "nl125", "label": "nl125 (Amsterdam, Netherlands)"},
        ],
    }
    daemon.account_details.update(dedicated_ip_status=1000, dedicated_ip_services=[pb.DedicatedIPService(server_ids=[2])])
    daemon.push_account()
    await wait_until(lambda: bool(instance.data.dedicated_ip_servers))
    assert {server["value"] for server in (await options())["server"]} == {"nl123", "nl124", "nl125"}

    daemon.country_names = ["Germany"]
    daemon.push_settings(pb.VPN_PROTOCOL_OPENVPN_UDP)
    await wait_until(lambda: instance.data.location_catalog is not None and instance.data.location_catalog.protocol == "OpenVPN (UDP)")
    assert await options() == {"country": ["Germany"], "city": [], "server": []}

    assert await hass.config_entries.async_unload(discovery_entry.entry_id)
    assert await options() == {"country": [], "city": [], "server": []}


@pytest.mark.parametrize(
    ("data", "error"),
    [
        ({"destination": ["NL", "Amsterdam"]}, vol.Invalid),
        ({"country": "   "}, vol.Invalid),
        ({"destination": "NL", "city": "Amsterdam"}, ServiceValidationError),
        ({"group": ""}, vol.Invalid),
        ({ATTR_CONFIG_ENTRY_ID: "unknown"}, ServiceValidationError),
    ],
)
async def test_connect_rejects_invalid_destinations(hass, discovery_entry, daemon, data, error):
    target = {ATTR_CONFIG_ENTRY_ID: discovery_entry.entry_id, **data}
    with pytest.raises(error):
        await hass.services.async_call(DOMAIN, CONNECT, target, blocking=True)
    assert not daemon.connect_requests


async def test_connect_defers_group_validation_to_daemon(hass, discovery_entry, daemon):
    daemon.command_error = grpc.StatusCode.UNAVAILABLE
    target = {ATTR_CONFIG_ENTRY_ID: discovery_entry.entry_id, "group": "unknown_group"}
    with pytest.raises(HomeAssistantError, match="UNAVAILABLE"):
        await hass.services.async_call(DOMAIN, CONNECT, target, blocking=True)
    assert daemon.connect_groups == ["unknown_group"]
