# GPLv3; attribution terms: see NOTICE.md.

"""Connect Home Assistant to a local NordVPN Linux daemon."""

from homeassistant.config_entries import ConfigEntry
from homeassistant.const import Platform
from homeassistant.core import HomeAssistant
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.typing import ConfigType

from ._transport import NordVPNClient
from .const import CONF_SOCKET_PATH, DOMAIN
from .coordinator import NordVPNCoordinator
from .services import CONNECT_ACTION, async_setup_services

CONFIG_SCHEMA = cv.config_entry_only_config_schema(DOMAIN)

PLATFORMS = (
    Platform.BINARY_SENSOR,
    Platform.SENSOR,
    Platform.SWITCH,
    Platform.SELECT,
    Platform.BUTTON,
    Platform.EVENT,
)

type NordVPNConfigEntry = ConfigEntry[NordVPNCoordinator]


async def async_setup(hass: HomeAssistant, config: ConfigType) -> bool:
    """Register actions for NordVPN daemon entries."""
    await async_setup_services(hass)
    return True


async def async_setup_entry(hass: HomeAssistant, entry: NordVPNConfigEntry) -> bool:
    """Read daemon state and set up connection and monitoring entities."""
    client = NordVPNClient(entry.data[CONF_SOCKET_PATH])
    coordinator = NordVPNCoordinator(hass, entry, client)
    try:
        registry = er.async_get(hass)
        retired = registry.async_get_entity_id("binary_sensor", DOMAIN, f"{entry.entry_id}_daemon_availability")
        if retired is not None and registry.async_get(retired).config_entry_id == entry.entry_id:
            registry.async_remove(retired)
        await coordinator.async_config_entry_first_refresh()
        entry.runtime_data = coordinator
        await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)
        if (connect_action := hass.data.get(CONNECT_ACTION)) is not None:
            connect_action.async_track_entry(entry, coordinator)
        coordinator.async_update_device_version()
    except BaseException:
        await coordinator.async_shutdown()
        await client.async_close()
        raise
    return True


async def async_unload_entry(hass: HomeAssistant, entry: NordVPNConfigEntry) -> bool:
    """Unload entities and release the daemon channel."""
    if not await hass.config_entries.async_unload_platforms(entry, PLATFORMS):
        return False
    await entry.runtime_data.async_shutdown()
    await entry.runtime_data.client.async_close()
    return True
