# GPLv3; attribution terms: see NOTICE.md.

"""NordVPN pause events for Home Assistant automations."""

from typing import ClassVar

from homeassistant.components.event import EventEntity
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.dispatcher import async_dispatcher_connect
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from . import NordVPNConfigEntry
from .const import SIGNAL_RECONNECT_FAILED
from .coordinator import NordVPNCoordinator
from .entity import NordVPNEntity

RECONNECT_FAILED = "reconnect_failed"


async def async_setup_entry(
    hass: HomeAssistant,
    entry: NordVPNConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    async_add_entities([NordVPNPauseEvent(entry.runtime_data)])


class NordVPNPauseEvent(NordVPNEntity, EventEntity):
    """Report failed automatic reconnections after a pause."""

    _attr_translation_key = "pause"
    _attr_event_types: ClassVar[list[str]] = [RECONNECT_FAILED]

    def __init__(self, coordinator: NordVPNCoordinator) -> None:
        super().__init__(coordinator, "pause_event")

    async def async_added_to_hass(self) -> None:
        await super().async_added_to_hass()
        assert self.coordinator.config_entry is not None
        self.async_on_remove(
            async_dispatcher_connect(
                self.hass,
                SIGNAL_RECONNECT_FAILED.format(self.coordinator.config_entry.entry_id),
                self._async_reconnect_failed,
            )
        )

    @callback
    def _async_reconnect_failed(self) -> None:
        self._trigger_event(RECONNECT_FAILED)
        self.async_write_ha_state()
