# GPLv3; attribution terms: see NOTICE.md.

"""Select the daemon's configured VPN protocol."""

from typing import ClassVar

from homeassistant.components.select import SelectEntity
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity import EntityCategory
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from . import NordVPNConfigEntry
from ._daemon_models import VPN_PROTOCOL_OPTIONS
from .coordinator import NordVPNCoordinator
from .entity import NordVPNEntity

PARALLEL_UPDATES = 0


async def async_setup_entry(
    hass: HomeAssistant,
    entry: NordVPNConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    async_add_entities([NordVPNProtocolSelect(entry.runtime_data)])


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
