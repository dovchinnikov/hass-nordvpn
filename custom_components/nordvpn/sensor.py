# GPLv3; attribution terms: see NOTICE.md.

"""NordVPN connection state sensor."""

from homeassistant.components.sensor import SensorDeviceClass, SensorEntity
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
    async_add_entities([NordVPNConnectionStateSensor(entry.runtime_data)])


class NordVPNConnectionStateSensor(NordVPNEntity, SensorEntity):
    """Expose the daemon's state, separate from availability."""

    _attr_translation_key = "connection_state"
    _attr_device_class = SensorDeviceClass.ENUM
    _attr_options = list(ConnectionState)
    _attr_icon = "mdi:vpn"

    def __init__(self, coordinator: NordVPNCoordinator) -> None:
        super().__init__(coordinator, "connection_state")

    @property
    def native_value(self) -> str:
        return self.coordinator.data
