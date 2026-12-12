# GPLv3; attribution terms: see NOTICE.md.

"""Home Assistant actions for connecting to and querying the daemon."""

import asyncio
from collections.abc import Iterator
from dataclasses import asdict, replace
from pathlib import Path
from typing import Any

import voluptuous as vol
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import ATTR_CONFIG_ENTRY_ID
from homeassistant.core import (
    HomeAssistant,
    ServiceCall,
    ServiceResponse,
    SupportsResponse,
    callback,
)
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers import service
from homeassistant.util.hass_dict import HassKey
from homeassistant.util.yaml import load_yaml_dict

from ._catalog import NordVPNLocations, NordVPNServers
from ._daemon_models import (
    NordVPNLocation,
    NordVPNRecentDestination,
    NordVPNServer,
    NordVPNServerGroup,
    daemon_location_tag,
)
from ._transport import NordVPNClient, NordVPNError
from .const import DOMAIN
from .coordinator import NordVPNCoordinator, NordVPNData

_ENTRY_FIELDS = {
    vol.Required(ATTR_CONFIG_ENTRY_ID): cv.string,
}

_CONNECT_LOCATION = vol.All(str, daemon_location_tag, vol.Length(min=1))

_CONNECT_SCHEMA = vol.Schema(
    {
        **_ENTRY_FIELDS,
        vol.Optional("country"): _CONNECT_LOCATION,
        vol.Optional("city"): _CONNECT_LOCATION,
        vol.Optional("server"): vol.All(str, str.strip, vol.Length(min=1)),
        vol.Optional("group"): vol.All(str, vol.Length(min=1)),
        vol.Optional("destination"): str,
    }
)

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


def _listed_servers(entries: tuple[NordVPNServer, ...], assigned_ids: set[int] | frozenset[int]) -> Iterator[NordVPNServer]:
    return (server for server in entries if NordVPNServerGroup.DEDICATED_IP not in server.groups or server.server_id in assigned_ids)


class NordVPNConnectAction:
    """Publish the loaded daemons' destination catalogs in the action form."""

    def __init__(self, hass: HomeAssistant, fields: dict[str, Any]) -> None:
        self._hass = hass
        self._fields = fields
        self._coordinators: dict[str, NordVPNCoordinator] = {}
        self._catalogs: list[tuple[NordVPNLocations | None, NordVPNServers | None, frozenset[int]]] = []
        self._options: dict[str, list[str] | list[dict[str, str]]] = {field: [] for field in ("country", "city", "server")}
        self._async_register()

    @callback
    def async_track_entry(self, entry: ConfigEntry, coordinator: NordVPNCoordinator) -> None:
        """Refresh choices when this entry's catalogs or assignments change."""
        self._coordinators[entry.entry_id] = coordinator
        remove_listener = coordinator.async_add_listener(self._async_update_options)

        @callback
        def async_untrack_entry() -> None:
            remove_listener()
            del self._coordinators[entry.entry_id]
            self._async_update_options()

        entry.async_on_unload(async_untrack_entry)
        self._async_update_options()

    @callback
    def _async_update_options(self) -> None:
        catalogs = []
        for coordinator in self._coordinators.values():
            if coordinator.subscription_available:
                data = coordinator.data
                assigned_ids = data.account.dedicated_ip_server_ids if data.account else frozenset()
                catalogs.append((data.location_catalog, data.server_catalog, assigned_ids))
        if catalogs == self._catalogs:
            return
        self._catalogs = catalogs

        countries: set[str] = set()
        cities: set[str] = set()
        servers: dict[str, str] = {}
        for locations, catalog, assigned_ids in catalogs:
            if locations is not None:
                countries.update(country.name for country in locations.countries)
                cities.update(city.name for country_cities in locations.city_lists.values() for city in country_cities)
            if catalog is None or catalog.entries is None:
                continue
            for server in _listed_servers(catalog.entries, assigned_ids):
                if locations is None and server.country:
                    countries.add(server.country)
                if server.city:
                    cities.add(server.city)
                location = ", ".join(filter(None, (server.city, server.country)))
                servers[server.tag] = f"{server.tag} ({location})" if location else server.tag

        options: dict[str, list[str] | list[dict[str, str]]] = {
            "country": sorted(countries, key=str.casefold),
            "city": sorted(cities, key=str.casefold),
            "server": [{"value": tag, "label": label} for tag, label in sorted(servers.items())],
        }
        if options != self._options:
            self._options = options
            self._async_register()

    @callback
    def _async_register(self) -> None:
        fields = self._fields.copy()
        for field, options in self._options.items():
            config = fields[field]["selector"]["select"] | {"options": options}
            fields[field] = fields[field] | {"selector": {"select": config}}
        service.async_set_service_schema(self._hass, DOMAIN, "connect", {"fields": fields})
        # A registration event tells existing HA frontends to reload action metadata.
        self._hass.services.async_register(DOMAIN, "connect", self._async_connect, schema=_CONNECT_SCHEMA)

    async def _async_connect(self, call: ServiceCall) -> None:
        entry = service.async_get_config_entry(self._hass, DOMAIN, call.data[ATTR_CONFIG_ENTRY_ID])
        country = call.data.get("country")
        city = call.data.get("city")
        server = call.data.get("server")
        if "destination" in call.data:
            if country or city or server:
                raise ServiceValidationError(translation_domain=DOMAIN, translation_key="connect_destination_conflict")
            # Keep existing YAML calls to the preview action working.
            tag = call.data["destination"].lower()
        elif server:
            tag = server.lower()
        else:
            tag = " ".join(filter(None, (country, city)))
        await entry.runtime_data.async_connect_to(tag, call.data.get("group", "").lower())


CONNECT_ACTION: HassKey[NordVPNConnectAction] = HassKey("nordvpn_connect_action")


async def async_setup_services(hass: HomeAssistant) -> None:
    """Register connection and discovery actions."""
    descriptions = await hass.async_add_executor_job(load_yaml_dict, str(Path(__file__).with_name("services.yaml")))
    hass.data[CONNECT_ACTION] = NordVPNConnectAction(hass, descriptions["connect"]["fields"])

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
            for server in _listed_servers(catalog.entries, assigned_ids)
            if server.matches_location(country, city) and (group is None or group in server.groups)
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
