# GPLv3; attribution terms: see NOTICE.md.

"""Select VPN protocol, destination and the next pause timeout."""

from typing import ClassVar

from homeassistant.components.select import SelectEntity
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity import EntityCategory
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from . import NordVPNConfigEntry
from ._daemon_models import VPN_PROTOCOL_OPTIONS, NordVPNServerGroup
from .const import AUTOMATIC_LOCATION, AUTOMATIC_SERVER_GROUP, PAUSE_TIMEOUT_OPTIONS
from .coordinator import NordVPNCoordinator
from .entity import NordVPNEntity

PARALLEL_UPDATES = 0


async def async_setup_entry(
    hass: HomeAssistant,
    entry: NordVPNConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    async_add_entities(
        [
            NordVPNProtocolSelect(entry.runtime_data),
            NordVPNLocationSelect(entry.runtime_data, city=False),
            NordVPNLocationSelect(entry.runtime_data, city=True),
            NordVPNServerSelect(entry.runtime_data, specialty=False),
            NordVPNServerSelect(entry.runtime_data, specialty=True),
            NordVPNPauseTimeoutSelect(entry.runtime_data),
        ]
    )


class NordVPNPauseTimeoutSelect(NordVPNEntity, SelectEntity):
    """Persist the duration used by the Pause button in native HA options."""

    _attr_translation_key = "pause_timeout"
    _attr_icon = "mdi:timer-pause-outline"
    _attr_options: ClassVar[list[str]] = list(PAUSE_TIMEOUT_OPTIONS)

    def __init__(self, coordinator: NordVPNCoordinator) -> None:
        super().__init__(coordinator, "pause_timeout")

    @property
    def current_option(self) -> str:
        return self.coordinator.data.pause_timeout

    async def async_select_option(self, option: str) -> None:
        self.coordinator.async_select_pause_timeout(option)


class NordVPNProtocolSelect(NordVPNEntity, SelectEntity):
    """Use settings snapshots and pushed changes as the source of truth."""

    _attr_translation_key = "protocol"
    _attr_icon = "mdi:tune-variant"
    _attr_entity_category = EntityCategory.CONFIG
    _attr_options: ClassVar[list[str]] = list(VPN_PROTOCOL_OPTIONS)

    def __init__(self, coordinator: NordVPNCoordinator) -> None:
        super().__init__(coordinator, "protocol")

    @property
    def available(self) -> bool:
        return super().available and self.current_option in self.options

    @property
    def current_option(self) -> str | None:
        return self.coordinator.data.settings.protocol

    async def async_select_option(self, option: str) -> None:
        await self.coordinator.async_set_protocol(option)


class NordVPNLocationSelect(NordVPNEntity, SelectEntity):
    """Select destinations while stopped, or switch an active tunnel."""

    def __init__(self, coordinator: NordVPNCoordinator, *, city: bool) -> None:
        key = "city" if city else "country"
        super().__init__(coordinator, key)
        self._city = city
        self._attr_translation_key = key
        self._attr_icon = "mdi:city" if city else "mdi:earth"

    @property
    def available(self) -> bool:
        catalog = self.coordinator.data.locations
        if not super().available or catalog is None or catalog.protocol != self.coordinator.data.settings.protocol:
            return False
        if not self._city:
            return True
        if self.coordinator.data.selected_country is None:
            return True
        country = catalog.country(self.coordinator.data.selected_country)
        return country is not None and catalog.city_country == country.tag and catalog.cities is not None

    @property
    def options(self) -> list[str]:
        catalog = self.coordinator.data.locations
        locations = ()
        if catalog is not None:
            if not self._city:
                locations = catalog.countries
            else:
                country = catalog.country(self.coordinator.data.selected_country)
                if country is not None and catalog.city_country == country.tag:
                    locations = catalog.cities or ()
        return [AUTOMATIC_LOCATION, *(item.name for item in locations)]

    @property
    def current_option(self) -> str | None:
        catalog = self.coordinator.data.locations
        data = self.coordinator.data
        value = data.selected_city if self._city else data.selected_country
        if value is None:
            return AUTOMATIC_LOCATION
        if catalog is not None:
            locations = catalog.cities or () if self._city else catalog.countries
            location = next((item for item in locations if item.matches(value)), None)
            if location is not None and location.name in self.options:
                return location.name
        return None

    async def async_select_option(self, option: str) -> None:
        await self.coordinator.async_select_location(option, city=self._city)


class NordVPNServerSelect(NordVPNEntity, SelectEntity):
    """Select a named server or a specialty group for manual connections."""

    def __init__(self, coordinator: NordVPNCoordinator, *, specialty: bool) -> None:
        key = "specialty_server" if specialty else "server"
        super().__init__(coordinator, key)
        self._specialty = specialty
        self._automatic = AUTOMATIC_SERVER_GROUP if specialty else AUTOMATIC_LOCATION
        self._attr_translation_key = key
        self._attr_icon = "mdi:server-security" if specialty else "mdi:server"

    @property
    def available(self) -> bool:
        data = self.coordinator.data
        catalog = data.server_catalog
        if self._specialty:
            return super().available and (catalog is not None or data.selected_group is not None)
        return super().available and ((catalog is not None and catalog.entries is not None) or data.selected_server is not None)

    @property
    def options(self) -> list[str]:
        data = self.coordinator.data
        if self._specialty:
            available = data.available_server_groups(data.selected_country, data.selected_city)
            values = [group.value for group in NordVPNServerGroup if group in available]
        else:
            values = list(dict.fromkeys(server.tag for server in data.manual_servers(data.selected_group)))
        return [self._automatic, *values]

    @property
    def current_option(self) -> str | None:
        data = self.coordinator.data
        selection = data.selected_group if self._specialty else data.selected_server
        if selection is None:
            return self._automatic
        return selection if selection in self.options else None

    async def async_select_option(self, option: str) -> None:
        await self.coordinator.async_select_server(option, specialty=self._specialty)
