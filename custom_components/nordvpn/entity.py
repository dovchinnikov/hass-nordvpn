# GPLv3; attribution terms: see NOTICE.md.

"""Shared NordVPN device information."""

from homeassistant.helpers.device_registry import DeviceEntryType, DeviceInfo
from homeassistant.helpers.update_coordinator import CoordinatorEntity

from .const import DOMAIN
from .coordinator import NordVPNCoordinator
from .monitoring import NordVPNMonitoringCoordinator


class NordVPNEntity(CoordinatorEntity[NordVPNCoordinator | NordVPNMonitoringCoordinator]):
    """Represent one part of the NordVPN software device."""

    _attr_has_entity_name = True

    def __init__(self, coordinator: NordVPNCoordinator | NordVPNMonitoringCoordinator, key: str) -> None:
        super().__init__(coordinator)
        assert coordinator.config_entry is not None
        entry_id = coordinator.config_entry.entry_id
        self._attr_unique_id = f"{entry_id}_{key}"
        self._attr_device_info = DeviceInfo(
            identifiers={(DOMAIN, entry_id)},
            name="NordVPN",
            manufacturer="Nord Security",
            model="NordVPN Linux daemon",
            entry_type=DeviceEntryType.SERVICE,
        )
