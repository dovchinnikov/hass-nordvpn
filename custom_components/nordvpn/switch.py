# GPLv3; attribution terms: see NOTICE.md.

"""NordVPN connection and configuration switches."""

from dataclasses import dataclass
from typing import Any

from homeassistant.components.switch import SwitchEntity, SwitchEntityDescription
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity import EntityCategory
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from . import NordVPNConfigEntry
from ._daemon_models import ConnectionState, NordVPNSetting
from .coordinator import NordVPNCoordinator
from .entity import NordVPNControlEntity

PARALLEL_UPDATES = 0


@dataclass(frozen=True, kw_only=True)
class NordVPNSettingDescription(SwitchEntityDescription):
    """Identify a boolean daemon preference and its setter."""

    key: NordVPNSetting
    entity_category: EntityCategory = EntityCategory.CONFIG


SETTINGS = (
    NordVPNSettingDescription(
        key=NordVPNSetting.POST_QUANTUM,
        translation_key="post_quantum",
        icon="mdi:shield-lock",
    ),
    NordVPNSettingDescription(
        key=NordVPNSetting.REAL_TIME_PROTECTION,
        translation_key="real_time_protection",
        icon="mdi:shield-check",
        entity_registry_enabled_default=False,
    ),
    NordVPNSettingDescription(
        key=NordVPNSetting.AUTO_CONNECT,
        translation_key="auto_connect",
        icon="mdi:connection",
        entity_registry_enabled_default=False,
    ),
    NordVPNSettingDescription(
        key=NordVPNSetting.LAN_DISCOVERY,
        translation_key="lan_discovery",
        icon="mdi:lan",
        entity_registry_enabled_default=False,
    ),
    NordVPNSettingDescription(
        key=NordVPNSetting.FIREWALL,
        translation_key="firewall",
        icon="mdi:wall-fire",
        entity_registry_enabled_default=False,
    ),
    NordVPNSettingDescription(
        key=NordVPNSetting.KILL_SWITCH,
        translation_key="kill_switch",
        icon="mdi:network-off",
        entity_registry_enabled_default=False,
    ),
    NordVPNSettingDescription(
        key=NordVPNSetting.ROUTING,
        translation_key="routing",
        icon="mdi:router-network",
        entity_registry_enabled_default=False,
    ),
    NordVPNSettingDescription(
        key=NordVPNSetting.ARP_IGNORE,
        translation_key="arp_ignore",
        icon="mdi:lan-disconnect",
        entity_registry_enabled_default=False,
    ),
    NordVPNSettingDescription(
        key=NordVPNSetting.ECH,
        translation_key="ech",
        icon="mdi:lock-outline",
    ),
    NordVPNSettingDescription(
        key=NordVPNSetting.ANALYTICS_CONSENT,
        translation_key="analytics_consent",
        icon="mdi:chart-box-outline",
    ),
    NordVPNSettingDescription(
        key=NordVPNSetting.MESHNET,
        translation_key="meshnet",
        icon="mdi:lan-connect",
        entity_registry_enabled_default=False,
    ),
)


async def async_setup_entry(
    hass: HomeAssistant,
    entry: NordVPNConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    async_add_entities(
        [
            NordVPNConnectionSwitch(entry.runtime_data),
            *(NordVPNSettingSwitch(entry.runtime_data, description) for description in SETTINGS),
        ]
    )


class NordVPNConnectionSwitch(NordVPNControlEntity, SwitchEntity):
    """Connect, cancel or disconnect, with state confirmed by the daemon."""

    _attr_translation_key = "connection"
    _attr_icon = "mdi:vpn"

    def __init__(self, coordinator: NordVPNCoordinator) -> None:
        super().__init__(coordinator, "connection")

    @property
    def is_on(self) -> bool | None:
        """Keep connecting and paused sessions on so Off can cancel them."""
        state = self.coordinator.data.status.state
        if state == ConnectionState.UNKNOWN:
            return None
        return state in {
            ConnectionState.CONNECTING,
            ConnectionState.CONNECTED,
            ConnectionState.PAUSED,
        }

    async def async_turn_on(self, **kwargs: Any) -> None:
        await self.coordinator.async_set_connected(True)

    async def async_turn_off(self, **kwargs: Any) -> None:
        await self.coordinator.async_set_connected(False)


class NordVPNSettingSwitch(NordVPNControlEntity, SwitchEntity):
    """Expose a configured preference, confirmed by the daemon subscription."""

    entity_description: NordVPNSettingDescription

    def __init__(self, coordinator: NordVPNCoordinator, description: NordVPNSettingDescription) -> None:
        super().__init__(coordinator, description.key)
        self.entity_description = description

    @property
    def available(self) -> bool:
        return super().available and (self.entity_description.key == NordVPNSetting.ANALYTICS_CONSENT or self.is_on is not None)

    @property
    def is_on(self) -> bool | None:
        return getattr(self.coordinator.data.settings, self.entity_description.key)

    async def async_turn_on(self, **kwargs: Any) -> None:
        await self.coordinator.async_set_setting(self.entity_description.key, True)

    async def async_turn_off(self, **kwargs: Any) -> None:
        await self.coordinator.async_set_setting(self.entity_description.key, False)
