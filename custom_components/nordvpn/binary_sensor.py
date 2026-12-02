# GPLv3; attribution terms: see NOTICE.md.

"""NordVPN daemon update status."""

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
    async_add_entities([NordVPNDaemonUpdateSensor(entry.runtime_data)])


class NordVPNDaemonUpdateSensor(NordVPNEntity, BinarySensorEntity):
    """Report the daemon's update flag using the existing version snapshot."""

    _attr_device_class = BinarySensorDeviceClass.UPDATE
    _attr_entity_category = EntityCategory.DIAGNOSTIC
    _attr_translation_key = "daemon_update_available"

    def __init__(self, coordinator: NordVPNCoordinator) -> None:
        super().__init__(coordinator, "daemon_update_available")

    @property
    def available(self) -> bool:
        return super().available and self.is_on is not None

    @property
    def is_on(self) -> bool | None:
        version = self.coordinator.data.version
        return version.update_available if version is not None else None
