# GPLv3; attribution terms: see NOTICE.md.

"""Expose the authenticated daemon subscription's availability."""

from homeassistant.components.binary_sensor import (
    BinarySensorDeviceClass,
    BinarySensorEntity,
)
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity import EntityCategory
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from . import NordVPNConfigEntry
from .coordinator import NordVPNCoordinator
from .entity import NordVPNEntity

PARALLEL_UPDATES = 0


async def async_setup_entry(
    hass: HomeAssistant,
    entry: NordVPNConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    async_add_entities([NordVPNDaemonAvailabilitySensor(entry.runtime_data)])


class NordVPNDaemonAvailabilitySensor(NordVPNEntity, BinarySensorEntity):
    """Remain readable when the daemon goes away, without a heartbeat poll."""

    _attr_translation_key = "daemon_availability"
    _attr_device_class = BinarySensorDeviceClass.CONNECTIVITY
    _attr_entity_category = EntityCategory.DIAGNOSTIC

    def __init__(self, coordinator: NordVPNCoordinator) -> None:
        super().__init__(coordinator, "daemon_availability")

    @property
    def available(self) -> bool:
        return True

    @property
    def is_on(self) -> bool:
        return self.coordinator.subscription_available and self.coordinator.last_update_success
