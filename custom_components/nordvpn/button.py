# GPLv3; attribution terms: see NOTICE.md.

"""Pause an active NordVPN tunnel or connect again while paused."""

from homeassistant.components.button import ButtonEntity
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
    async_add_entities([NordVPNPauseButton(entry.runtime_data)])


class NordVPNPauseButton(NordVPNEntity, ButtonEntity):
    """Use the daemon's pause timer and wait for pushed state confirmation."""

    _attr_translation_key = "pause"

    def __init__(self, coordinator: NordVPNCoordinator) -> None:
        super().__init__(coordinator, "pause")

    @property
    def available(self) -> bool:
        return super().available and self.coordinator.data.status.state in {
            ConnectionState.CONNECTED,
            ConnectionState.PAUSED,
        }

    @property
    def icon(self) -> str:
        return "mdi:play" if self.coordinator.data.status.state == ConnectionState.PAUSED else "mdi:pause"

    async def async_press(self) -> None:
        await self.coordinator.async_toggle_pause()
