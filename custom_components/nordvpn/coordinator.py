# GPLv3; attribution terms: see NOTICE.md.

"""Keep reactive daemon state separate from polled tunnel measurements."""

import asyncio
import logging
from collections.abc import AsyncGenerator
from contextlib import aclosing, suppress
from dataclasses import dataclass, replace

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant, callback
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed

from ._catalog import NordVPNLocations
from ._daemon_models import (
    ConnectionState,
    NordVPNAccount,
    NordVPNAccountEvent,
    NordVPNLoginEvent,
    NordVPNSetting,
    NordVPNSettings,
    NordVPNStatus,
    NordVPNUpdate,
    NordVPNVersion,
    NordVPNVersionEvent,
)
from ._transport import NordVPNClient, NordVPNCommandError, NordVPNError
from .const import AUTOMATIC_LOCATION, CONF_CITY, CONF_COUNTRY, CONF_PAUSE_TIMEOUT, DEFAULT_PAUSE_TIMEOUT, DOMAIN, PAUSE_TIMEOUT_OPTIONS
from .monitoring import NordVPNMeasurements, NordVPNMonitoringCoordinator

_RECONNECT_INITIAL_DELAY = 1.0

_RECONNECT_MAX_DELAY = 30.0


_LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class NordVPNData:
    """Connection and configured settings received through the subscription."""

    status: NordVPNStatus
    settings: NordVPNSettings
    logged_in: bool | None = None
    account: NordVPNAccount | None = None
    version: NordVPNVersion | None = None
    locations: NordVPNLocations | None = None
    selected_country: str | None = None
    selected_city: str | None = None
    pause_timeout: str = DEFAULT_PAUSE_TIMEOUT


class NordVPNCoordinator(DataUpdateCoordinator[NordVPNData]):
    """Share one push subscription for connection state and settings."""

    def __init__(self, hass: HomeAssistant, entry: ConfigEntry, client: NordVPNClient) -> None:
        super().__init__(
            hass,
            _LOGGER,
            name=DOMAIN,
            config_entry=entry,
            always_update=False,
        )
        self.client = client
        self._entry = entry
        self._command_lock = asyncio.Lock()
        self._state_task: asyncio.Task[None] | None = None
        self._states: AsyncGenerator[NordVPNUpdate] | None = None
        self.subscription_available = False
        self.connection_revision = 0
        self.monitoring = NordVPNMonitoringCoordinator(self)
        self._monitoring_task: asyncio.Task[None] | None = None
        self._monitoring_refresh_pending = False
        self._account_task: asyncio.Task[None] | None = None
        self._version_task: asyncio.Task[None] | None = None
        self._account_refresh_pending = False
        self._version_refresh_pending = False
        self._account_revision = 0
        self._version_revision = 0
        self._locations_task: asyncio.Task[None] | None = None
        self._locations_refresh_pending = False
        self._locations_force_refresh = False
        self._locations_revision = 0

    @property
    def device_info(self) -> dr.DeviceInfo:
        """Describe the service, including its currently known daemon version."""
        info = dr.DeviceInfo(
            identifiers={(DOMAIN, self._entry.entry_id)},
            name="NordVPN",
            manufacturer="Nord Security",
            model="NordVPN Linux daemon",
            entry_type=dr.DeviceEntryType.SERVICE,
        )
        if self.data.version is not None:
            info["sw_version"] = self.data.version.version
        return info

    @callback
    def async_update_device_version(self) -> None:
        """Publish Service info before removing this entry's retired version sensor."""
        version = self.data.version
        if version is None:
            return
        registry = dr.async_get(self.hass)
        device = registry.async_get_device_by_identifier((DOMAIN, self._entry.entry_id), self._entry.entry_id)
        if device is None:
            return
        if device.sw_version != version.version:
            registry.async_update_device(device.id, sw_version=version.version)
        entities = er.async_get(self.hass)
        entity_id = entities.async_get_entity_id("sensor", DOMAIN, f"{self._entry.entry_id}_version")
        if entity_id is not None and entities.async_get(entity_id).config_entry_id == self._entry.entry_id:
            entities.async_remove(entity_id)

    async def _async_update_data(self) -> NordVPNData:
        if self._state_task is not None:
            if not self.subscription_available:
                raise UpdateFailed("State subscription is unavailable")
            return self.data

        updates = self.client.async_updates()
        try:
            status = await anext(updates)
            assert isinstance(status, NordVPNStatus)
            settings = await self.client.async_get_settings()
        except BaseException as err:
            await updates.aclose()
            if isinstance(err, NordVPNError):
                raise UpdateFailed(str(err)) from err
            raise
        self.subscription_available = True
        self.monitoring.async_set_updated_data(NordVPNMeasurements.from_status(status, self.connection_revision))
        self._states = updates
        self._state_task = self._entry.async_create_background_task(
            self.hass,
            self._async_listen(updates),
            "NordVPN state subscription",
            eager_start=False,
        )
        self._queue_account_refresh()
        self._queue_version_refresh()
        self._queue_locations_refresh(countries=True)
        pause_timeout = self._entry.options.get(CONF_PAUSE_TIMEOUT, DEFAULT_PAUSE_TIMEOUT)
        return NordVPNData(
            status,
            settings,
            selected_country=self._entry.options.get(CONF_COUNTRY),
            selected_city=self._entry.options.get(CONF_CITY),
            pause_timeout=(pause_timeout if pause_timeout in PAUSE_TIMEOUT_OPTIONS else DEFAULT_PAUSE_TIMEOUT),
        )

    @callback
    def async_select_pause_timeout(self, option: str) -> None:
        """Save the next pause duration without touching a running daemon timer."""
        if option not in PAUSE_TIMEOUT_OPTIONS:
            raise ServiceValidationError(f"Unsupported pause timeout: {option}")
        self.hass.config_entries.async_update_entry(self._entry, options={**self._entry.options, CONF_PAUSE_TIMEOUT: option})
        self.async_set_updated_data(replace(self.data, pause_timeout=option))

    def _save_destination(self, country: str | None, city: str | None) -> None:
        """Store the chosen destination through HA's native config-entry API."""
        previous_country = self.data.selected_country
        options = dict(self._entry.options)
        for key, value in ((CONF_COUNTRY, country), (CONF_CITY, city)):
            if value is None:
                options.pop(key, None)
            else:
                options[key] = value
        self.hass.config_entries.async_update_entry(self._entry, options=options)
        data = replace(self.data, selected_country=country, selected_city=city)
        self.async_set_updated_data(data)
        if previous_country != data.selected_country:
            self._queue_locations_refresh()

    def _destination_tag(self, country: str | None, city: str | None) -> str:
        if country is None:
            return ""
        catalog = self.data.locations
        if catalog is None or catalog.protocol != self.data.settings.protocol:
            raise NordVPNCommandError(message="Destination catalog is unavailable")
        location = catalog.country(country)
        if location is None:
            raise NordVPNCommandError(message="Choose a country available for the configured protocol")
        if city is None:
            return location.tag
        if catalog.city_country != location.tag or catalog.cities is None or not any(item.tag == city for item in catalog.cities):
            raise NordVPNCommandError(message="Choose a city available in the selected country")
        return f"{location.tag} {city}"

    def _queue_locations_refresh(self, *, countries: bool = False) -> None:
        self._locations_revision += 1
        self._locations_refresh_pending = True
        self._locations_force_refresh |= countries
        if self._locations_task is None or self._locations_task.done():
            self._locations_task = self._entry.async_create_background_task(
                self.hass,
                self._async_refresh_locations(),
                "NordVPN destination catalog",
                eager_start=False,
            )

    async def _async_refresh_locations(self) -> None:
        while self._locations_refresh_pending:
            self._locations_refresh_pending = False
            force = self._locations_force_refresh
            self._locations_force_refresh = False
            revision = self._locations_revision
            protocol = self.data.settings.protocol
            previous = self.data.locations
            if not self.subscription_available or protocol is None:
                self.async_set_updated_data(replace(self.data, locations=None))
                continue
            try:
                countries = (
                    await self.client.async_get_countries()
                    if force or previous is None or previous.protocol != protocol
                    else previous.countries
                )
            except NordVPNError as err:
                _LOGGER.debug("Unable to read NordVPN countries: %s", err)
                if self.subscription_available and revision == self._locations_revision:
                    self.async_set_updated_data(replace(self.data, locations=None))
                continue
            if not self.subscription_available or revision != self._locations_revision:
                continue
            catalog = NordVPNLocations(protocol, countries)
            country = catalog.country(self.data.selected_country)
            if country is not None:
                catalog = replace(catalog, city_country=country.tag, cities=None)
                if (
                    not force
                    and previous is not None
                    and previous.protocol == protocol
                    and previous.city_country == country.tag
                    and previous.cities is not None
                ):
                    catalog = replace(catalog, cities=previous.cities)
                else:
                    # Publish the countries before waiting on a possibly slow city read.
                    self.async_set_updated_data(replace(self.data, locations=catalog))
                    try:
                        cities = await self.client.async_get_cities(country.tag)
                    except NordVPNError as err:
                        _LOGGER.debug("Unable to read NordVPN cities: %s", err)
                        continue
                    catalog = replace(catalog, cities=cities)
            if self.subscription_available and revision == self._locations_revision:
                self.async_set_updated_data(replace(self.data, locations=catalog))

    def _async_update_monitoring(self, status: NordVPNStatus, *, snapshot: bool) -> None:
        # Subsequent connection events omit uptime. Clear the old session's
        # readings and request measurements without blocking the push listener.
        self.monitoring.async_set_updated_data(
            NordVPNMeasurements.from_status(status, self.connection_revision) if snapshot else NordVPNMeasurements()
        )
        self._monitoring_refresh_pending = status.state == ConnectionState.CONNECTED
        if self._monitoring_refresh_pending and (self._monitoring_task is None or self._monitoring_task.done()):
            self._monitoring_task = self._entry.async_create_background_task(
                self.hass,
                self._async_refresh_monitoring(),
                "NordVPN tunnel measurements",
                eager_start=False,
            )

    async def _async_refresh_monitoring(self) -> None:
        while self._monitoring_refresh_pending:
            self._monitoring_refresh_pending = False
            await self.monitoring.async_refresh()

    def _queue_account_refresh(self) -> None:
        self._account_refresh_pending = True
        if self._account_task is None or self._account_task.done():
            self._account_task = self._entry.async_create_background_task(
                self.hass,
                self._async_refresh_account(),
                "NordVPN account metadata",
                eager_start=False,
            )

    def _queue_version_refresh(self) -> None:
        self._version_refresh_pending = True
        if self._version_task is None or self._version_task.done():
            self._version_task = self._entry.async_create_background_task(
                self.hass,
                self._async_refresh_version(),
                "NordVPN daemon version",
                eager_start=False,
            )

    async def _async_refresh_account(self) -> None:
        while self._account_refresh_pending:
            self._account_refresh_pending = False
            revision = self._account_revision
            try:
                logged_in = await self.client.async_get_login_status()
            except NordVPNError as err:
                _LOGGER.debug("Unable to read NordVPN login status: %s", err)
                if self.subscription_available and revision == self._account_revision:
                    self.async_set_updated_data(replace(self.data, logged_in=None, account=None))
                continue
            if not self.subscription_available or revision != self._account_revision:
                continue
            self.async_set_updated_data(replace(self.data, logged_in=logged_in, account=None))
            if not logged_in:
                continue
            try:
                account = await self.client.async_get_account()
            except NordVPNError as err:
                _LOGGER.debug("Unable to read NordVPN account metadata: %s", err)
                continue
            if self.subscription_available and revision == self._account_revision:
                self.async_set_updated_data(replace(self.data, account=account))

    async def _async_refresh_version(self) -> None:
        while self._version_refresh_pending:
            self._version_refresh_pending = False
            revision = self._version_revision
            try:
                version = await self.client.async_get_version()
            except NordVPNError as err:
                _LOGGER.debug("Unable to read NordVPN daemon version: %s", err)
                version = None
            if self.subscription_available and revision == self._version_revision:
                self.async_set_updated_data(replace(self.data, version=version))
                self.async_update_device_version()

    def _async_handle_diagnostic_event(self, update: NordVPNUpdate) -> bool:
        if isinstance(update, NordVPNLoginEvent):
            self._account_revision += 1
            self.async_set_updated_data(replace(self.data, logged_in=update.logged_in, account=None))
            self._account_refresh_pending = False
            if update.logged_in:
                self._queue_account_refresh()
            return True
        if isinstance(update, NordVPNAccountEvent):
            self._account_revision += 1
            if self.data.account is not None and update.subscription_expires_at is not None:
                account = replace(
                    self.data.account,
                    subscription_expires_at=update.subscription_expires_at or None,
                )
                self.async_set_updated_data(replace(self.data, account=account))
            self._queue_account_refresh()
            return True
        if isinstance(update, NordVPNVersionEvent):
            self._version_revision += 1
            self._queue_version_refresh()
            return True
        return False

    async def _async_listen(self, updates: AsyncGenerator[NordVPNUpdate]) -> None:
        delay = _RECONNECT_INITIAL_DELAY
        refresh_settings = False
        while True:
            try:
                async with aclosing(updates):
                    async for update in updates:
                        if self._async_handle_diagnostic_event(update):
                            continue
                        snapshot = refresh_settings
                        previous_protocol = self.data.settings.protocol
                        if isinstance(update, NordVPNStatus):
                            self.connection_revision += 1
                            settings = self.data.settings
                            if refresh_settings:
                                settings = await self.client.async_get_settings()
                                refresh_settings = False
                            data = replace(self.data, status=update, settings=settings)
                            if snapshot:
                                data = replace(
                                    data,
                                    logged_in=None,
                                    account=None,
                                    version=None,
                                    locations=None,
                                )
                        else:
                            assert isinstance(update, NordVPNSettings)
                            data = replace(self.data, settings=update)
                        self.subscription_available = True
                        self.async_set_updated_data(data)
                        if snapshot or data.settings.protocol != previous_protocol:
                            self._queue_locations_refresh(countries=True)
                        delay = _RECONNECT_INITIAL_DELAY
                        if isinstance(update, NordVPNStatus):
                            self._async_update_monitoring(update, snapshot=snapshot)
                            if snapshot:
                                self._queue_account_refresh()
                                self._queue_version_refresh()
            except NordVPNError as err:
                self.subscription_available = False
                self.connection_revision += 1
                self._monitoring_refresh_pending = False
                self._account_revision += 1
                self._version_revision += 1
                self._account_refresh_pending = False
                self._version_refresh_pending = False
                self._locations_revision += 1
                self._locations_refresh_pending = False
                self._locations_force_refresh = False
                error = UpdateFailed(str(err))
                self.async_set_update_error(error)
                self.monitoring.async_set_update_error(error)
            await asyncio.sleep(delay)
            delay = min(delay * 2, _RECONNECT_MAX_DELAY)
            updates = self.client.async_updates()
            self._states = updates
            refresh_settings = True

    async def async_set_connected(self, connected: bool) -> None:
        """Send a command; pushed daemon state remains the source of truth."""
        try:
            if not connected and self.data.status.state == ConnectionState.CONNECTING:
                # Connect holds the command lock until its stream completes.
                # Interrupt it first, including connections started outside HA.
                await self.client.async_cancel_connect()
            async with self._command_lock:
                if connected:
                    await self._async_connect()
                else:
                    # Disconnect also handles a connect that won the cancel race.
                    await self.client.async_set_connected(connected)
        except NordVPNError as err:
            raise HomeAssistantError(
                translation_domain=DOMAIN,
                translation_key="command_failed",
                translation_placeholders={"error": str(err)},
            ) from err

    async def _async_connect(self) -> None:
        """Connect using saved preferences while the command lock is held."""
        tag = self._destination_tag(self.data.selected_country, self.data.selected_city) if self.data.selected_country is not None else None
        await self.client.async_set_connected(True, server_tag=tag)

    async def async_toggle_pause(self) -> None:
        """Pause while connected or connect early while paused; follow pushed state."""
        async with self._command_lock:
            try:
                if (
                    not self.subscription_available
                    or not self.last_update_success
                    or self.data.status.state not in {ConnectionState.CONNECTED, ConnectionState.PAUSED}
                ):
                    raise NordVPNCommandError(message="VPN must be connected or paused to toggle pause")
                if self.data.status.state == ConnectionState.PAUSED:
                    await self._async_connect()
                else:
                    await self.client.async_pause(PAUSE_TIMEOUT_OPTIONS[self.data.pause_timeout])
            except NordVPNError as err:
                raise HomeAssistantError(
                    translation_domain=DOMAIN,
                    translation_key="command_failed",
                    translation_placeholders={"error": str(err)},
                ) from err

    async def async_set_setting(self, setting: NordVPNSetting, enabled: bool) -> None:
        """Serialize settings with connection commands; leave state to push updates."""
        async with self._command_lock:
            try:
                await self.client.async_set_setting(setting, enabled)
            except NordVPNError as err:
                raise HomeAssistantError(
                    translation_domain=DOMAIN,
                    translation_key="command_failed",
                    translation_placeholders={"error": str(err)},
                ) from err

    async def async_set_protocol(self, protocol: str) -> None:
        """Serialize protocol changes with connection and setting commands."""
        async with self._command_lock:
            try:
                await self.client.async_set_protocol(protocol)
            except NordVPNError as err:
                raise HomeAssistantError(
                    translation_domain=DOMAIN,
                    translation_key="command_failed",
                    translation_placeholders={"error": str(err)},
                ) from err

    async def async_select_location(self, option: str, *, city: bool) -> None:
        """Choose a destination; switch it live only when already connected."""
        switch_live = self.data.status.state == ConnectionState.CONNECTED
        async with self._command_lock:
            try:
                catalog = self.data.locations
                if not self.subscription_available or catalog is None or catalog.protocol != self.data.settings.protocol:
                    raise NordVPNCommandError(message="Destination catalog is unavailable")
                if city and self.data.selected_country is None:
                    if option != AUTOMATIC_LOCATION:
                        raise NordVPNCommandError(message="Choose a country before choosing a city")
                    tag = ""
                    selected_country = selected_city = None
                elif city:
                    country = catalog.country(self.data.selected_country)
                    if country is None or catalog.city_country != country.tag or catalog.cities is None:
                        raise NordVPNCommandError(message="Choose a country before choosing a city")
                    if option == AUTOMATIC_LOCATION:
                        tag = country.tag
                        selected_city = None
                    else:
                        location = next(
                            (item for item in catalog.cities if item.name == option),
                            None,
                        )
                        if location is None:
                            raise NordVPNCommandError(message="City is not available in the selected country")
                        tag = f"{country.tag} {location.tag}"
                        selected_city = location.tag
                    selected_country = country.tag
                elif option == AUTOMATIC_LOCATION:
                    tag = ""
                    selected_country = selected_city = None
                else:
                    location = next(
                        (item for item in catalog.countries if item.name == option),
                        None,
                    )
                    if location is None:
                        raise NordVPNCommandError(message="Country is not available for the configured protocol")
                    tag = location.tag
                    selected_country, selected_city = location.tag, None
                if switch_live and self.data.status.state == ConnectionState.CONNECTED:
                    await self.client.async_set_connected(True, server_tag=tag)
                self._save_destination(selected_country, selected_city)
            except NordVPNError as err:
                raise HomeAssistantError(
                    translation_domain=DOMAIN,
                    translation_key="command_failed",
                    translation_placeholders={"error": str(err)},
                ) from err

    async def async_shutdown(self) -> None:
        """Stop both coordinators, the listener and pending measurement reads."""
        if self._state_task is not None:
            self._state_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._state_task
            self._state_task = None
        self._monitoring_refresh_pending = False
        if self._monitoring_task is not None:
            self._monitoring_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._monitoring_task
            self._monitoring_task = None
        self._account_refresh_pending = False
        self._version_refresh_pending = False
        self._locations_refresh_pending = False
        self._locations_force_refresh = False
        for task in (self._account_task, self._version_task, self._locations_task):
            if task is not None:
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
        self._account_task = self._version_task = None
        self._locations_task = None
        await self.monitoring.async_shutdown()
        await super().async_shutdown()
        if self._states is not None:
            await self._states.aclose()
            self._states = None
        self.subscription_available = False
