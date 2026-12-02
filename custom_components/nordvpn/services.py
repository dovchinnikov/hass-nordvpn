# GPLv3; attribution terms: see NOTICE.md.

"""Read-only Home Assistant actions for daemon discovery."""

import asyncio
from dataclasses import asdict, replace

import voluptuous as vol
from homeassistant.const import ATTR_CONFIG_ENTRY_ID
from homeassistant.core import (
    HomeAssistant,
    ServiceCall,
    ServiceResponse,
    SupportsResponse,
    callback,
)
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers import service

from ._catalog import NordVPNLocations
from ._daemon_models import (
    NordVPNLocation,
    NordVPNRecentDestination,
    NordVPNServerGroup,
)
from ._transport import NordVPNClient, NordVPNError
from .const import DOMAIN
from .coordinator import NordVPNCoordinator, NordVPNData

_ENTRY_FIELDS = {
    vol.Required(ATTR_CONFIG_ENTRY_ID): cv.string,
}

_RECENT_LIMIT = 10


def _lookup_error(err: NordVPNError) -> HomeAssistantError:
    return HomeAssistantError(
        translation_domain=DOMAIN,
        translation_key="lookup_failed",
        translation_placeholders={"error": str(err)},
    )


def _recent_country(
    destination: NordVPNRecentDestination,
    location: NordVPNLocations,
    data: NordVPNData,
) -> NordVPNLocation | None:
    country = location.country(destination.country or destination.country_code)
    catalog = data.server_catalog
    if country is not None or destination.country_code is None or catalog is None or catalog.entries is None:
        return country
    return next(
        (
            country
            for server in catalog.entries
            if server.matches_location(destination.country_code, None) and (country := location.country(server.country)) is not None
        ),
        None,
    )


def _resolve_recent_destination(
    destination: NordVPNRecentDestination, data: NordVPNData
) -> tuple[NordVPNRecentDestination, NordVPNLocation | None] | None:
    """Resolve a daemon history row to a destination offered by HA."""
    catalog = data.server_catalog
    location = data.location_catalog
    country = destination.country_code or destination.country
    city = destination.city
    selected_country = None
    if destination.server is not None:
        if catalog is None or catalog.entries is None:
            return None
        server = next(
            (server for server in catalog.entries if server.tag == destination.server),
            None,
        )
        if server is None:
            return None
        dedicated_ip = NordVPNServerGroup.DEDICATED_IP
        if dedicated_ip in server.groups or destination.group == dedicated_ip:
            if server not in data.dedicated_ip_servers:
                return None
            # The daemon records an exact Dedicated IP connection without a group.
            return (
                replace(destination, type="server_with_group", group=dedicated_ip),
                None,
            )
        if location is not None:
            selected_country = location.country(server.country)

    if destination.group is not None and destination.group not in data.available_server_groups(country, city):
        return None
    cities = None
    if destination.server is None and country is not None and location is not None:
        selected_country = _recent_country(destination, location, data)
        if selected_country is not None:
            cities = location.city_lists.get(selected_country.tag)
        elif destination.country is not None:
            return None
    if destination.server is None and city is not None:
        if cities is not None:
            if not any(item.matches(city) for item in cities):
                return None
        elif (
            catalog is not None
            and catalog.entries is not None
            and not any(server.matches_location(country, city) for server in catalog.entries)
        ):
            return None
    if destination.group in {
        NordVPNServerGroup.DEDICATED_IP,
        NordVPNServerGroup.DEDICATED_SERVER,
    }:
        selected_country = None
    return destination, selected_country


def _resolve_recent_destinations(
    destinations: tuple[NordVPNRecentDestination, ...], data: NordVPNData, limit: int
) -> list[tuple[NordVPNRecentDestination, NordVPNLocation | None]]:
    return [resolved for destination in destinations if (resolved := _resolve_recent_destination(destination, data)) is not None][:limit]


async def _async_read_recent_cities(client: NordVPNClient, country: str) -> tuple[str, tuple[NordVPNLocation, ...]]:
    try:
        return country, await client.async_get_cities(country)
    except NordVPNError:
        return country, ()


def _recent_response_row(
    destination: NordVPNRecentDestination,
    country: NordVPNLocation | None,
    city_lists: dict[str, tuple[NordVPNLocation, ...]],
) -> dict[str, str]:
    response = {key: value for key, value in asdict(destination).items() if value is not None}
    if country is not None:
        response["country_option"] = country.name
        if destination.server is None and destination.city is not None:
            for city in city_lists.get(country.tag, ()):
                if city.matches(destination.city):
                    response["city_option"] = city.name
                    break
    return response


@callback
def async_setup_services(hass: HomeAssistant) -> None:
    """Register daemon-level lookups with native HA response data."""

    def coordinator(call: ServiceCall) -> NordVPNCoordinator:
        entry = service.async_get_config_entry(hass, DOMAIN, call.data[ATTR_CONFIG_ENTRY_ID])
        return entry.runtime_data

    async def async_get_recommended_location(call: ServiceCall) -> ServiceResponse:
        try:
            location = await coordinator(call).client.async_get_recommended_location()
        except NordVPNError as err:
            raise _lookup_error(err) from err
        return {"location": asdict(location) if location is not None else None}

    async def async_get_recent_destinations(call: ServiceCall) -> ServiceResponse:
        instance = coordinator(call)
        try:
            destinations = await instance.client.async_get_recent_destinations()
        except NordVPNError as err:
            raise _lookup_error(err) from err
        data = instance.data
        resolved = _resolve_recent_destinations(destinations, data, call.data["limit"])
        location = data.location_catalog
        city_lists = {}
        if instance.subscription_available and location is not None:
            missing = {
                country.tag
                for destination, country in resolved
                if country is not None
                and destination.server is None
                and destination.city is not None
                and country.tag not in location.city_lists
            }
            if missing:
                city_lists = dict(await asyncio.gather(*(_async_read_recent_cities(instance.client, tag) for tag in missing)))
                current = instance.data
                if current is not data:
                    if current.location_catalog is not location or current.settings is not data.settings:
                        # The Cities reads may belong to a superseded catalog.
                        city_lists = {}
                    location = current.location_catalog
                    resolved = _resolve_recent_destinations(destinations, current, call.data["limit"])
            if location is not None:
                city_lists.update(location.city_lists)
        return {
            "destinations": [
                _recent_response_row(
                    destination,
                    country if instance.subscription_available else None,
                    city_lists,
                )
                for destination, country in resolved
            ],
        }

    async def async_get_servers(call: ServiceCall) -> ServiceResponse:
        instance = coordinator(call)
        data = instance.data
        catalog = data.server_catalog
        if not instance.subscription_available or catalog is None or catalog.entries is None:
            raise HomeAssistantError(translation_domain=DOMAIN, translation_key="catalog_unavailable")
        country = call.data.get("country")
        city = call.data.get("city")
        group = call.data.get("group")
        assigned_ids = {server.server_id for server in data.dedicated_ip_servers}
        servers = [
            {
                "server": server.tag,
                "hostname": server.hostname,
                "country": server.country,
                "country_code": server.country_code,
                "city": server.city,
                "groups": sorted(server.groups),
            }
            for server in catalog.entries
            if server.matches_location(country, city)
            and (group is None or group in server.groups)
            and (NordVPNServerGroup.DEDICATED_IP not in server.groups or server.server_id in assigned_ids)
        ]
        return {
            "protocol": catalog.protocol,
            "specialty_groups": sorted(data.available_server_groups(country, city)),
            "servers": servers,
        }

    hass.services.async_register(
        DOMAIN,
        "get_recommended_location",
        async_get_recommended_location,
        schema=vol.Schema(_ENTRY_FIELDS),
        supports_response=SupportsResponse.ONLY,
    )
    hass.services.async_register(
        DOMAIN,
        "get_recent_destinations",
        async_get_recent_destinations,
        schema=vol.Schema(
            {
                **_ENTRY_FIELDS,
                vol.Optional("limit", default=_RECENT_LIMIT): vol.All(cv.positive_int, vol.Range(min=1, max=_RECENT_LIMIT)),
            }
        ),
        supports_response=SupportsResponse.ONLY,
    )
    hass.services.async_register(
        DOMAIN,
        "get_servers",
        async_get_servers,
        schema=vol.Schema(
            {
                **_ENTRY_FIELDS,
                vol.Optional("country"): cv.string,
                vol.Optional("city"): cv.string,
                vol.Optional("group"): vol.In(tuple(NordVPNServerGroup)),
            }
        ),
        supports_response=SupportsResponse.ONLY,
    )
