# GPLv3; attribution terms: see NOTICE.md.

"""Shared NordVPN device information."""

from homeassistant.helpers.update_coordinator import CoordinatorEntity

from ._docs import CONTROL_DESCRIPTIONS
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
        connection = coordinator.connection if isinstance(coordinator, NordVPNMonitoringCoordinator) else coordinator
        self._attr_device_info = connection.device_info


class NordVPNControlEntity(NordVPNEntity):
    """Expose control help in More Info without recording it."""

    _unrecorded_attributes = frozenset({"description"})

    def __init__(self, coordinator: NordVPNCoordinator, key: str) -> None:
        super().__init__(coordinator, key)
        self._attr_extra_state_attributes = {
            "description": CONTROL_DESCRIPTIONS[key],
        }
