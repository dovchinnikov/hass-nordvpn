# GPLv3; attribution terms: see NOTICE.md.

"""Select VPN protocol, destination and the next pause timeout."""

from typing import ClassVar, Literal

from homeassistant.components.select import SelectEntity
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity import EntityCategory
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from . import NordVPNConfigEntry
from ._daemon_models import (
    VPN_PROTOCOL_OPTIONS,
    NordVPNLocation,
    NordVPNServerGroup,
    daemon_location_tag,
)
from .const import AUTOMATIC_LOCATION, AUTOMATIC_SERVER_GROUP, PAUSE_TIMEOUT_OPTIONS
from .coordinator import NordVPNCoordinator
from .entity import NordVPNControlEntity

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
            NordVPNAutoConnectSelect(entry.runtime_data, "country", icon="mdi:earth"),
            NordVPNAutoConnectSelect(entry.runtime_data, "city", icon="mdi:city"),
            NordVPNAutoConnectSelect(entry.runtime_data, "group", icon="mdi:server-security"),
            NordVPNPauseTimeoutSelect(entry.runtime_data),
        ]
    )


class NordVPNPauseTimeoutSelect(NordVPNControlEntity, SelectEntity):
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


class NordVPNProtocolSelect(NordVPNControlEntity, SelectEntity):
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


class NordVPNLocationSelect(NordVPNControlEntity, SelectEntity):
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

    @property
    def extra_state_attributes(self) -> dict[str, str]:
        attributes = self._attr_extra_state_attributes
        data = self.coordinator.data
        location = data.recommended_location
        if self._city or not self.available or not data.manual_target_is_automatic or location is None:
            return attributes
        return attributes | {
            key: value
            for key, value in (
                ("recommended_country", location.country),
                ("recommended_country_code", location.country_code),
                ("recommended_city", location.city),
            )
            if value is not None
        }

    async def async_select_option(self, option: str) -> None:
        await self.coordinator.async_select_location(option, city=self._city)


class NordVPNServerSelect(NordVPNControlEntity, SelectEntity):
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


class NordVPNAutoConnectSelect(NordVPNControlEntity, SelectEntity):
    """Edit the daemon's startup destination from the Configuration section."""

    _attr_entity_category = EntityCategory.CONFIG
    _attr_entity_registry_enabled_default = False

    def __init__(
        self,
        coordinator: NordVPNCoordinator,
        destination: Literal["country", "city", "group"],
        *,
        icon: str,
    ) -> None:
        key = f"auto_connect_{destination}"
        super().__init__(coordinator, key)
        self._destination = destination
        self._attr_translation_key = key
        self._attr_icon = icon

    @property
    def _locations(self) -> tuple[NordVPNLocation, ...] | None:
        data = self.coordinator.data
        catalog = data.location_catalog
        if catalog is None:
            return None
        if self._destination == "country":
            return catalog.countries
        if data.settings.auto_connect_country is None:
            return ()
        country = catalog.auto_connect_country(data.settings)
        return catalog.city_lists.get(country.tag) if country is not None else None

    @property
    def available(self) -> bool:
        data = self.coordinator.data
        if not super().available or data.settings.auto_connect is not True:
            return False
        if self._destination == "group":
            return data.server_catalog is not None or bool(data.settings.auto_connect_group)
        return self._locations is not None

    @property
    def options(self) -> list[str]:
        data = self.coordinator.data
        if self._destination == "group":
            available = data.auto_connect_groups
            current = data.settings.auto_connect_group_tag
            return [
                AUTOMATIC_SERVER_GROUP,
                *(group.value for group in NordVPNServerGroup if group in available or group == current),
            ]
        return [AUTOMATIC_LOCATION, *(item.name for item in self._locations or ())]

    @property
    def current_option(self) -> str | None:
        settings = self.coordinator.data.settings
        if self._destination == "group":
            return settings.auto_connect_group_tag if settings.auto_connect_group else AUTOMATIC_SERVER_GROUP
        value = settings.auto_connect_city if self._destination == "city" else settings.auto_connect_country
        if value is None:
            return AUTOMATIC_LOCATION
        tag = daemon_location_tag(value)
        return next((item.name for item in self._locations or () if item.matches(tag)), None)

    async def async_select_option(self, option: str) -> None:
        await self.coordinator.async_select_auto_connect(option, destination=self._destination)
