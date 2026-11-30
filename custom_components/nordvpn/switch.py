# GPLv3; attribution terms: see NOTICE.md.

"""NordVPN connection switch."""

from typing import Any

from homeassistant.components.switch import SwitchEntity
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from . import NordVPNConfigEntry
from ._daemon_models import ConnectionState
from .coordinator import NordVPNCoordinator
from .entity import NordVPNEntity

PARALLEL_UPDATES = 0


async def async_setup_entry(
    hass: HomeAssistant,
    entry: NordVPNConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    async_add_entities([NordVPNConnectionSwitch(entry.runtime_data)])


class NordVPNConnectionSwitch(NordVPNEntity, SwitchEntity):
    """Connect or disconnect, with state confirmed by the daemon."""

    _attr_translation_key = "connection"
    _attr_icon = "mdi:vpn"

    def __init__(self, coordinator: NordVPNCoordinator) -> None:
        super().__init__(coordinator, "connection")

    @property
    def is_on(self) -> bool | None:
        """Only a confirmed active tunnel is on."""
        state = self.coordinator.data.status.state
        if state == ConnectionState.UNKNOWN:
            return None
        return state == ConnectionState.CONNECTED

    async def async_turn_on(self, **kwargs: Any) -> None:
        await self.coordinator.async_set_connected(True)

    async def async_turn_off(self, **kwargs: Any) -> None:
        await self.coordinator.async_set_connected(False)
