# GPLv3; attribution terms: see NOTICE.md.

"""NordVPN status, optional connection readings and diagnostics."""

from dataclasses import dataclass
from datetime import datetime
from math import ceil, floor
from time import monotonic
from typing import Any, ClassVar

from homeassistant.components.sensor import (
    SensorDeviceClass,
    SensorEntity,
    SensorEntityDescription,
    SensorStateClass,
)
from homeassistant.const import UnitOfInformation, UnitOfTime
from homeassistant.core import CALLBACK_TYPE, HomeAssistant, callback
from homeassistant.helpers.entity import EntityCategory
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.event import async_call_later

from . import NordVPNConfigEntry
from ._daemon_models import ConnectionState
from .coordinator import NordVPNCoordinator
from .entity import NordVPNEntity

PARALLEL_UPDATES = 0


@dataclass(frozen=True, kw_only=True)
class NordVPNSensorDescription(SensorEntityDescription):
    """Describe a connection field or a polled tunnel measurement."""

    field: str
    monitoring: bool = False


SENSORS = (
    NordVPNSensorDescription(
        key="connection_city",
        entity_registry_enabled_default=False,
        field="city",
        translation_key="connection_city",
        icon="mdi:city",
    ),
    NordVPNSensorDescription(
        key="connection_country",
        entity_registry_enabled_default=False,
        field="country",
        translation_key="connection_country",
        icon="mdi:earth",
    ),
    NordVPNSensorDescription(
        key="connection_protocol",
        entity_registry_enabled_default=False,
        field="current_protocol",
        translation_key="connection_protocol",
        icon="mdi:swap-horizontal",
    ),
    NordVPNSensorDescription(
        key="connection_technology",
        entity_registry_enabled_default=False,
        field="current_technology",
        translation_key="connection_technology",
        icon="mdi:vpn",
    ),
    NordVPNSensorDescription(
        key="connection_hostname",
        entity_registry_enabled_default=False,
        field="hostname",
        translation_key="connection_hostname",
        icon="mdi:dns",
    ),
    NordVPNSensorDescription(
        key="connection_ip",
        entity_registry_enabled_default=False,
        field="ip",
        translation_key="connection_ip",
        icon="mdi:ip-network",
    ),
    NordVPNSensorDescription(
        key="connection_post_quantum",
        entity_registry_enabled_default=False,
        field="post_quantum",
        translation_key="connection_post_quantum",
        icon="mdi:shield-lock",
        device_class=SensorDeviceClass.ENUM,
        options=["enabled", "disabled"],
    ),
    NordVPNSensorDescription(
        key="connection_server",
        entity_registry_enabled_default=False,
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
        options=[state for state in ConnectionState if state != ConnectionState.UNKNOWN],
    ),
    NordVPNSensorDescription(
        key="connection_tx_bytes",
        entity_registry_enabled_default=False,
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
        entity_registry_enabled_default=False,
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
        entity_registry_enabled_default=False,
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
            NordVPNAccountSensor(entry.runtime_data),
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
        self._cancel_pause_tick: CALLBACK_TYPE | None = None
        if description.key == "status":
            self.entity_id = "sensor.nordvpn_connection"

    async def async_added_to_hass(self) -> None:
        """Keep Status attributes current even when optional sensors are disabled."""
        await super().async_added_to_hass()
        if self.entity_description.key == "status":
            self.async_on_remove(self._async_stop_pause_countdown)
            self.async_on_remove(self.coordinator.monitoring.async_add_listener(self._handle_coordinator_update))
            self._async_schedule_pause_tick()

    @callback
    def _handle_coordinator_update(self) -> None:
        if self.entity_description.key == "status":
            self._async_schedule_pause_tick()
        super()._handle_coordinator_update()

    @callback
    def _async_schedule_pause_tick(self) -> None:
        status = self.coordinator.data.status
        if (
            not self.available
            or status.state != ConnectionState.PAUSED
            or status.pause_deadline is None
            or status.pause_deadline <= monotonic()
        ):
            self._async_stop_pause_countdown()
        elif self._cancel_pause_tick is None:
            self._cancel_pause_tick = async_call_later(self.hass, 1, self._async_pause_tick)

    @callback
    def _async_stop_pause_countdown(self) -> None:
        if self._cancel_pause_tick is not None:
            self._cancel_pause_tick()
            self._cancel_pause_tick = None

    @callback
    def _async_pause_tick(self, _now: datetime) -> None:
        self._cancel_pause_tick = None
        self._handle_coordinator_update()

    @property
    def extra_state_attributes(self) -> dict[str, str | int | bool]:
        """Expose only current readings for the daemon-confirmed connection state."""
        if self.entity_description.key != "status" or not self.available:
            return {}
        status = self.coordinator.data.status
        if status.state == ConnectionState.PAUSED:
            if status.paused_at is None or status.pause_deadline is None:
                return {}
            return {
                "paused_at": status.paused_at.isoformat(),
                "pause_remaining_duration": max(0, ceil(status.pause_deadline - monotonic())),
            }
        if status.state != ConnectionState.CONNECTED:
            return {}
        attributes: dict[str, str | int | bool | None] = {
            "city": status.city,
            "country": status.country,
            "protocol": status.current_protocol,
            "technology": status.current_technology,
            "hostname": status.hostname,
            "ip": status.ip,
            "post_quantum_vpn": status.post_quantum,
            "server": status.server,
            "country_code": status.country_code,
            "requested_country": status.requested_country,
            "requested_country_code": status.requested_country_code,
            "requested_city": status.requested_city,
            "requested_server": status.requested_server,
            "requested_server_group": status.requested_server_group,
            "connection_origin": status.connection_origin,
            "obfuscated": status.obfuscated,
            "is_mesh_peer": status.is_mesh_peer,
            "ech": status.ech,
        }
        monitoring = self.coordinator.monitoring
        if monitoring.last_update_success and monitoring.data.connection_revision == self.coordinator.connection_revision:
            attributes.update(
                tx_bytes=monitoring.data.tx_bytes,
                rx_bytes=monitoring.data.rx_bytes,
                uptime=(floor(monitoring.data.uptime) if monitoring.data.uptime is not None else None),
            )
        return {key: value for key, value in attributes.items() if value is not None}

    @property
    def native_value(self) -> Any:
        data = self.coordinator.data
        if self.entity_description.monitoring:
            return getattr(data, self.entity_description.field)
        return getattr(data.status, self.entity_description.field)


class NordVPNAccountSensor(NordVPNValueSensor):
    """Login state and non-secret account details from snapshots and events."""

    _attr_translation_key = "account"
    _attr_icon = "mdi:account-check"
    _attr_device_class = SensorDeviceClass.ENUM
    _attr_options: ClassVar[list[str]] = ["logged_in", "logged_out"]
    _attr_entity_category = EntityCategory.DIAGNOSTIC

    def __init__(self, coordinator: NordVPNCoordinator) -> None:
        # Keep the existing unique ID so registered HA entities retain their IDs.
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
