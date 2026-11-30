# GPLv3; attribution terms: see NOTICE.md.

"""NordVPN connection, location and tunnel monitoring sensors."""

from dataclasses import dataclass
from typing import Any, ClassVar

from homeassistant.components.sensor import (
    SensorDeviceClass,
    SensorEntity,
    SensorEntityDescription,
    SensorStateClass,
)
from homeassistant.const import UnitOfInformation, UnitOfTime
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity import EntityCategory
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from . import NordVPNConfigEntry
from ._daemon_models import ConnectionState
from .coordinator import NordVPNCoordinator
from .entity import NordVPNEntity

PARALLEL_UPDATES = 0


@dataclass(frozen=True, kw_only=True)
class NordVPNSensorDescription(SensorEntityDescription):
    """Select a daemon status field or the configured protocol."""

    field: str
    settings: bool = False
    monitoring: bool = False


SENSORS = (
    NordVPNSensorDescription(
        key="connection_city",
        field="city",
        translation_key="connection_city",
        icon="mdi:city",
    ),
    NordVPNSensorDescription(
        key="connection_country",
        field="country",
        translation_key="connection_country",
        icon="mdi:earth",
    ),
    NordVPNSensorDescription(
        key="connection_protocol",
        field="current_protocol",
        translation_key="connection_protocol",
        icon="mdi:swap-horizontal",
    ),
    NordVPNSensorDescription(
        key="connection_technology",
        field="current_technology",
        translation_key="connection_technology",
        icon="mdi:vpn",
    ),
    NordVPNSensorDescription(
        key="connection_hostname",
        field="hostname",
        translation_key="connection_hostname",
        icon="mdi:dns",
    ),
    NordVPNSensorDescription(
        key="connection_ip",
        field="ip",
        translation_key="connection_ip",
        icon="mdi:ip-network",
    ),
    NordVPNSensorDescription(
        key="connection_post_quantum",
        field="post_quantum",
        translation_key="connection_post_quantum",
        icon="mdi:shield-lock",
        device_class=SensorDeviceClass.ENUM,
        options=["enabled", "disabled"],
    ),
    NordVPNSensorDescription(
        key="protocol",
        field="protocol",
        settings=True,
        translation_key="protocol",
        icon="mdi:tune-variant",
    ),
    NordVPNSensorDescription(
        key="connection_server",
        field="server",
        translation_key="connection_server",
        icon="mdi:server",
    ),
    NordVPNSensorDescription(
        key="status",
        field="state",
        translation_key="status",
        icon="mdi:vpn",
        device_class=SensorDeviceClass.ENUM,
        options=list(ConnectionState),
    ),
    NordVPNSensorDescription(
        key="connection_tx_bytes",
        monitoring=True,
        field="tx_bytes",
        translation_key="connection_tx_bytes",
        icon="mdi:upload-network",
        device_class=SensorDeviceClass.DATA_SIZE,
        native_unit_of_measurement=UnitOfInformation.BYTES,
        state_class=SensorStateClass.TOTAL_INCREASING,
        suggested_display_precision=0,
    ),
    NordVPNSensorDescription(
        key="connection_rx_bytes",
        monitoring=True,
        field="rx_bytes",
        translation_key="connection_rx_bytes",
        icon="mdi:download-network",
        device_class=SensorDeviceClass.DATA_SIZE,
        native_unit_of_measurement=UnitOfInformation.BYTES,
        state_class=SensorStateClass.TOTAL_INCREASING,
        suggested_display_precision=0,
    ),
    NordVPNSensorDescription(
        key="connection_uptime",
        monitoring=True,
        field="uptime",
        translation_key="connection_uptime",
        icon="mdi:timer-outline",
        device_class=SensorDeviceClass.DURATION,
        native_unit_of_measurement=UnitOfTime.SECONDS,
        suggested_display_precision=0,
    ),
)


async def async_setup_entry(
    hass: HomeAssistant,
    entry: NordVPNConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    async_add_entities(
        [
            *(NordVPNSensor(entry.runtime_data, description) for description in SENSORS),
            NordVPNLoginSensor(entry.runtime_data),
            NordVPNVersionSensor(entry.runtime_data),
        ]
    )


class NordVPNValueSensor(NordVPNEntity, SensorEntity):
    """Unavailable readings are never presented as an unknown sensor state."""

    @property
    def available(self) -> bool:
        return super().available and self.native_value not in (
            None,
            ConnectionState.UNKNOWN,
        )


class NordVPNSensor(NordVPNValueSensor):
    """Expose one field from the shared daemon snapshot."""

    entity_description: NordVPNSensorDescription

    def __init__(self, coordinator: NordVPNCoordinator, description: NordVPNSensorDescription) -> None:
        super().__init__(
            coordinator.monitoring if description.monitoring else coordinator,
            description.key,
        )
        self.entity_description = description

    @property
    def native_value(self) -> Any:
        data = self.coordinator.data
        if self.entity_description.monitoring:
            return getattr(data, self.entity_description.field)
        source = data.settings if self.entity_description.settings else data.status
        return getattr(source, self.entity_description.field)


class NordVPNLoginSensor(NordVPNValueSensor):
    """Login state and non-secret account details from snapshots and events."""

    _attr_translation_key = "login_status"
    _attr_icon = "mdi:account-check"
    _attr_device_class = SensorDeviceClass.ENUM
    _attr_options: ClassVar[list[str]] = ["logged_in", "logged_out"]
    _attr_entity_category = EntityCategory.DIAGNOSTIC

    def __init__(self, coordinator: NordVPNCoordinator) -> None:
        super().__init__(coordinator, "login_status")

    @property
    def native_value(self) -> str | None:
        logged_in = self.coordinator.data.logged_in
        if logged_in is None:
            return None
        return "logged_in" if logged_in else "logged_out"

    @property
    def extra_state_attributes(self) -> dict[str, str | None]:
        account = self.coordinator.data.account
        if not self.coordinator.data.logged_in or account is None:
            return {}
        return {key: value for key, value in account.attributes().items() if value is not None}


class NordVPNVersionSensor(NordVPNValueSensor):
    """Installed daemon version, refreshed on startup and relevant events."""

    _attr_translation_key = "version"
    _attr_icon = "mdi:information-outline"
    _attr_entity_category = EntityCategory.DIAGNOSTIC

    def __init__(self, coordinator: NordVPNCoordinator) -> None:
        super().__init__(coordinator, "version")

    @property
    def native_value(self) -> str | None:
        version = self.coordinator.data.version
        return version.version if version is not None else None

    @property
    def extra_state_attributes(self) -> dict[str, bool]:
        version = self.coordinator.data.version
        return {"update_available": version.update_available} if version is not None else {}
