# GPLv3; attribution terms: see NOTICE.md.

"""Match raw daemon locations to catalog tags across discovery and selection."""

import grpc
import pytest
from homeassistant import config_entries
from homeassistant.const import ATTR_CONFIG_ENTRY_ID

from custom_components.nordvpn._proto import nordvpn_pb2 as pb
from custom_components.nordvpn.const import DOMAIN


@pytest.mark.parametrize(
    ("code", "country", "country_tag", "city", "city_tag"),
    [
        (
            "LA",
            "Lao People's Democratic Republic",
            "Lao_Peoples_Democratic_Republic",
            "Vientiane",
            "Vientiane",
        ),
        ("CA", "Canada", "Canada", "St. John's", "St_Johns"),
    ],
)
async def test_catalog_tags_match_raw_server_and_history_locations(hass, daemon, wait_until, code, country, country_tag, city, city_tag):
    daemon.country_names = [country_tag]
    daemon.city_names = {country_tag: [city_tag]}
    server_tag = f"{code.lower()}1"
    daemon.servers_by_protocol[daemon.protocol] = pb.ServersResponse(
        servers=pb.ServersMap(
            servers_by_country=[
                pb.ServerCountry(
                    country_code=code,
                    country_name=country,
                    cities=[
                        pb.ServerCity(
                            city_name=city,
                            servers=[
                                pb.Server(
                                    id=1,
                                    host_name=f"{server_tag}.nordvpn.com",
                                    server_groups=[pb.STANDARD_VPN_SERVERS],
                                ),
                            ],
                        ),
                    ],
                ),
            ]
        )
    )
    daemon.recent_destinations = [
        pb.RecentConnectionModel(connection_type=pb.CITY, country=country, country_code=code, city=city),
        pb.RecentConnectionModel(
            connection_type=pb.SPECIFIC_SERVER,
            specific_server=server_tag,
            country=country,
            country_code=code,
            city=city,
        ),
    ]
    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": config_entries.SOURCE_USER},
        data={"socket_path": daemon.socket_path},
    )
    entry = result["result"]
    coordinator = entry.runtime_data
    target = {ATTR_CONFIG_ENTRY_ID: entry.entry_id}

    try:
        await wait_until(lambda: coordinator.data.location_catalog is not None and coordinator.data.server_catalog is not None)
        raw_destination = {
            "type": "city",
            "country": country,
            "country_code": code,
            "city": city,
            "country_option": country_tag.replace("_", " "),
        }
        exact_destination = {**raw_destination, "type": "server", "server": server_tag}
        daemon.cities_error = grpc.StatusCode.UNAVAILABLE
        recent = await hass.services.async_call(
            DOMAIN,
            "get_recent_destinations",
            target,
            blocking=True,
            return_response=True,
        )
        assert recent == {"destinations": [raw_destination, exact_destination]}

        daemon.cities_error = None
        recent = await hass.services.async_call(
            DOMAIN,
            "get_recent_destinations",
            target,
            blocking=True,
            return_response=True,
        )
        destination, exact = recent["destinations"]
        assert recent == {
            "destinations": [
                {**raw_destination, "city_option": city_tag.replace("_", " ")},
                exact_destination,
            ],
        }
        assert not entry.options
        assert not coordinator.data.location_catalog.city_lists
        assert not daemon.connect_requests

        await hass.services.async_call(
            "select",
            "select_option",
            {
                "entity_id": "select.nordvpn_country",
                "option": exact["country_option"],
            },
            blocking=True,
        )
        await wait_until(
            lambda: coordinator.data.location_catalog.city_country == country_tag and coordinator.data.location_catalog.cities is not None
        )
        assert exact["server"] in hass.states.get("select.nordvpn_server").attributes["options"]
        await hass.services.async_call(
            "select",
            "select_option",
            {"entity_id": "select.nordvpn_city", "option": destination["city_option"]},
            blocking=True,
        )
        assert [server.tag for server in coordinator.data.manual_servers(None)] == [
            server_tag,
        ]
        for country_filter, city_filter in (
            (country, city),
            (country_tag, city_tag),
            (code.lower(), city_tag),
        ):
            servers = await hass.services.async_call(
                DOMAIN,
                "get_servers",
                {**target, "country": country_filter, "city": city_filter},
                blocking=True,
                return_response=True,
            )
            assert [(server["country"], server["city"]) for server in servers["servers"]] == [(country, city)]

        cached = await hass.services.async_call(
            DOMAIN,
            "get_recent_destinations",
            target,
            blocking=True,
            return_response=True,
        )
        assert cached == recent

        await hass.services.async_call(
            "switch",
            "turn_on",
            {"entity_id": "switch.nordvpn_connection"},
            blocking=True,
        )
        assert daemon.connect_requests == [f"{country_tag} {city_tag}"]
    finally:
        assert await hass.config_entries.async_unload(entry.entry_id)
