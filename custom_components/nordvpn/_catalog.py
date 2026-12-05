# GPLv3; attribution terms: see NOTICE.md.

"""Maintain the daemon's protocol-specific destination catalogs."""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING

from homeassistant.config_entries import ConfigEntry

from ._daemon_models import (
    NordVPNLocation,
    NordVPNServer,
    NordVPNServerGroup,
    NordVPNSettings,
    daemon_location_tag,
)
from ._transport import NordVPNError

if TYPE_CHECKING:
    from .coordinator import NordVPNCoordinator

_LOGGER = logging.getLogger(__name__)

_CATALOG_RETRY_DELAYS = (0.25, 1.0, 3.0, 6.0)


async def _async_wait_for_catalog_retry(requested: asyncio.Event, delay: float) -> None:
    """Wait for backoff to elapse or the current request to be superseded."""
    with suppress(TimeoutError):
        async with asyncio.timeout(delay):
            await requested.wait()


@dataclass(frozen=True)
class NordVPNLocations:
    """A protocol-specific catalog with cities for each selected country."""

    protocol: str
    countries: tuple[NordVPNLocation, ...]
    city_country: str | None = None
    city_lists: dict[str, tuple[NordVPNLocation, ...]] = field(default_factory=dict)

    def country(self, value: str | None) -> NordVPNLocation | None:
        return next((item for item in self.countries if item.matches(value)), None)

    @property
    def cities(self) -> tuple[NordVPNLocation, ...] | None:
        return () if self.city_country is None else self.city_lists.get(self.city_country)

    def auto_connect_country(self, settings: NordVPNSettings) -> NordVPNLocation | None:
        if settings.auto_connect_country is None:
            return None
        return self.country(daemon_location_tag(settings.auto_connect_country))


@dataclass(frozen=True)
class NordVPNServers:
    """Catalog of protocol-compatible named servers and advertised groups."""

    protocol: str
    entries: tuple[NordVPNServer, ...] | None
    advertised_groups: frozenset[NordVPNServerGroup]


class NordVPNCatalog:
    """Load destination choices and the automatic recommendation in the background."""

    def __init__(self, coordinator: "NordVPNCoordinator", entry: ConfigEntry) -> None:
        self._coordinator = coordinator
        self._entry = entry
        self._locations_task: asyncio.Task[None] | None = None
        self._locations_refresh_requested = asyncio.Event()
        self._locations_force_refresh = False
        self._locations_revision = 0
        self._servers_task: asyncio.Task[None] | None = None
        self._servers_refresh_requested = asyncio.Event()
        self._servers_revision = 0
        self._recommendation_task: asyncio.Task[None] | None = None
        self._recommendation_refresh_pending = False
        self._recommendation_revision = 0

    def queue_refresh(self) -> None:
        """Refresh the destination catalogs and the automatic recommendation."""
        self.queue_locations_refresh(countries=True)
        self._queue_servers_refresh()
        self.queue_recommendation_refresh()

    def queue_locations_refresh(self, *, countries: bool = False) -> None:
        self._locations_revision += 1
        self._locations_refresh_requested.set()
        self._locations_force_refresh |= countries
        if self._locations_task is None or self._locations_task.done():
            self._locations_task = self._entry.async_create_background_task(
                self._coordinator.hass,
                self._async_refresh_locations(),
                "NordVPN destination catalog",
                eager_start=False,
            )

    async def _async_refresh_locations(self) -> None:
        coordinator = self._coordinator
        while self._locations_refresh_requested.is_set():
            self._locations_refresh_requested.clear()
            force = self._locations_force_refresh
            self._locations_force_refresh = False
            revision = self._locations_revision
            protocol = coordinator.data.settings.protocol
            if not coordinator.subscription_available:
                continue
            if protocol is None:
                coordinator.async_set_updated_data(replace(coordinator.data, locations=None))
                continue
            for delay in (0, *_CATALOG_RETRY_DELAYS):
                if delay:
                    await _async_wait_for_catalog_retry(self._locations_refresh_requested, delay)
                if not self._location_request_is_current(revision):
                    break
                if await self._async_read_locations(protocol, revision, force=force):
                    break
                force = False

    def _location_request_is_current(self, revision: int) -> bool:
        return self._coordinator.subscription_available and revision == self._locations_revision

    async def _async_read_locations(self, protocol: str, revision: int, *, force: bool) -> bool:
        coordinator = self._coordinator
        previous = coordinator.data.locations
        try:
            countries = (
                await coordinator.client.async_get_countries()
                if force or previous is None or previous.protocol != protocol
                else previous.countries
            )
        except NordVPNError as err:
            _LOGGER.debug("Unable to read NordVPN countries: %s", err)
            if self._location_request_is_current(revision) and previous is not None:
                coordinator.async_set_updated_data(replace(coordinator.data, locations=None))
            return False
        if not self._location_request_is_current(revision):
            return False
        catalog = NordVPNLocations(protocol, countries)
        settings = coordinator.data.settings
        manual_country = catalog.country(coordinator.data.selected_country)
        auto_country = catalog.auto_connect_country(settings) if settings.auto_connect else None
        country_tags = {item.tag for item in (manual_country, auto_country) if item}
        city_lists = {}
        if not force and previous is not None and previous.protocol == protocol:
            city_lists = {tag: cities for tag, cities in previous.city_lists.items() if tag in country_tags}
        catalog = replace(
            catalog,
            city_country=manual_country.tag if manual_country else None,
            city_lists=city_lists,
        )
        if catalog != previous:
            coordinator.async_set_updated_data(replace(coordinator.data, locations=catalog))
        return all(await asyncio.gather(*(self._async_refresh_cities(tag, revision) for tag in country_tags.difference(city_lists))))

    async def _async_refresh_cities(self, country: str, revision: int) -> bool:
        coordinator = self._coordinator
        if not self._location_request_is_current(revision):
            return False
        try:
            cities = await coordinator.client.async_get_cities(country)
        except NordVPNError as err:
            _LOGGER.debug("Unable to read NordVPN cities for %s: %s", country, err)
            return False
        catalog = coordinator.data.locations
        if catalog is not None and self._location_request_is_current(revision):
            catalog = replace(catalog, city_lists={**catalog.city_lists, country: cities})
            coordinator.async_set_updated_data(replace(coordinator.data, locations=catalog))
        return True

    def _queue_servers_refresh(self) -> None:
        self._servers_revision += 1
        self._servers_refresh_requested.set()
        if self._servers_task is None or self._servers_task.done():
            self._servers_task = self._entry.async_create_background_task(
                self._coordinator.hass,
                self._async_refresh_servers(),
                "NordVPN server catalog",
                eager_start=False,
            )

    async def _async_refresh_servers(self) -> None:
        while self._servers_refresh_requested.is_set():
            self._servers_refresh_requested.clear()
            revision = self._servers_revision
            protocol = self._coordinator.data.settings.protocol
            if not self._coordinator.subscription_available or protocol is None:
                continue
            await self._async_read_servers(protocol, revision)

    def _server_request_is_current(self, revision: int) -> bool:
        return self._coordinator.subscription_available and revision == self._servers_revision

    async def _async_read_server_catalog_part[T](self, name: str, read: Callable[[], Awaitable[T]]) -> T | None:
        try:
            return await read()
        except NordVPNError as err:
            _LOGGER.debug("Unable to read NordVPN %s: %s", name, err)
            return None

    async def _async_read_servers(self, protocol: str, revision: int) -> None:
        coordinator = self._coordinator
        entries, groups = await asyncio.gather(
            self._async_read_server_catalog_part("servers", coordinator.client.async_get_servers),
            self._async_read_server_catalog_part("groups", coordinator.client.async_get_groups),
            return_exceptions=True,
        )
        if isinstance(entries, BaseException):
            raise entries
        if isinstance(groups, BaseException):
            raise groups
        retry_groups = groups is None
        for delay in (*_CATALOG_RETRY_DELAYS, None):
            if not self._server_request_is_current(revision):
                return
            self._publish_server_catalog(protocol, entries, groups)
            if delay is None or (entries is not None and not retry_groups):
                return
            await _async_wait_for_catalog_retry(self._servers_refresh_requested, delay)
            if not self._server_request_is_current(revision):
                return
            if entries is None:
                entries = await self._async_read_server_catalog_part("servers", coordinator.client.async_get_servers)
                # Groups can return successfully before the server list is loaded.
                if entries is not None and self._server_request_is_current(revision):
                    self._publish_server_catalog(protocol, entries, groups)
                    retry_groups = True
            if retry_groups and self._server_request_is_current(revision):
                result = await self._async_read_server_catalog_part("groups", coordinator.client.async_get_groups)
                if result is not None:
                    groups = result
                    retry_groups = False

    def _publish_server_catalog(
        self,
        protocol: str,
        entries: tuple[NordVPNServer, ...] | None,
        groups: frozenset[NordVPNServerGroup] | None,
    ) -> None:
        coordinator = self._coordinator
        catalog = NordVPNServers(protocol, entries, groups or frozenset())
        if catalog == coordinator.data.servers:
            return
        previous = coordinator.data.server_catalog
        coordinator.async_set_updated_data(replace(coordinator.data, servers=catalog))
        # The preview may have read the daemon's cache before this catalog loaded.
        if (
            entries is not None
            and (previous is None or previous.entries is None)
            and coordinator.data.manual_target_is_automatic
            and coordinator.data.recommended_location is None
        ):
            self.queue_recommendation_refresh(after_server_catalog=True)

    def queue_recommendation_refresh(self, *, after_server_catalog: bool = False) -> None:
        if not after_server_catalog:
            self._recommendation_revision += 1
        self._recommendation_refresh_pending = True
        if self._recommendation_task is None or self._recommendation_task.done():
            self._recommendation_task = self._entry.async_create_background_task(
                self._coordinator.hass,
                self._async_refresh_recommendation(),
                "NordVPN Automatic destination preview",
                eager_start=False,
            )

    async def _async_refresh_recommendation(self) -> None:
        coordinator = self._coordinator
        while self._recommendation_refresh_pending:
            self._recommendation_refresh_pending = False
            revision = self._recommendation_revision
            if (
                not coordinator.subscription_available
                or not coordinator.data.manual_target_is_automatic
                or coordinator.data.settings.protocol is None
            ):
                continue
            try:
                recommended = await coordinator.client.async_get_recommended_location()
            except NordVPNError as err:
                _LOGGER.debug("Unable to read the NordVPN recommendation: %s", err)
                recommended = None
            if coordinator.subscription_available and revision == self._recommendation_revision:
                if recommended is not None:
                    # A useful result also satisfies a retry queued by the catalog.
                    self._recommendation_refresh_pending = False
                if recommended != coordinator.data.recommended_location:
                    coordinator.async_set_updated_data(replace(coordinator.data, recommended_location=recommended))

    def invalidate(self) -> None:
        """Supersede requests and wake any tasks waiting to retry."""
        self._locations_revision += 1
        self._locations_refresh_requested.set()
        self._locations_force_refresh = False
        self._servers_revision += 1
        self._servers_refresh_requested.set()
        self._recommendation_revision += 1
        self._recommendation_refresh_pending = False

    def clear_refresh_requests(self) -> None:
        """Clear pending refresh requests during shutdown."""
        self._locations_refresh_requested.clear()
        self._locations_force_refresh = False
        self._servers_refresh_requested.clear()
        self._recommendation_refresh_pending = False

    async def async_shutdown(self) -> None:
        """Cancel and join all catalog tasks."""
        for task in (
            self._locations_task,
            self._servers_task,
            self._recommendation_task,
        ):
            if task is not None:
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
        self._locations_task = self._servers_task = None
        self._recommendation_task = None
