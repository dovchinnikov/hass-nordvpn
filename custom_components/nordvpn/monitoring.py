# GPLv3; attribution terms: see NOTICE.md.

"""Poll measurements for the active NordVPN tunnel."""

import logging
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, Self

from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed

from ._daemon_models import ConnectionState, NordVPNStatus
from ._transport import NordVPNError
from .const import CONF_POLL_INTERVAL, DEFAULT_POLL_INTERVAL, DOMAIN

if TYPE_CHECKING:
    from .coordinator import NordVPNCoordinator

_LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class NordVPNMeasurements:
    """The only values updated by periodic status reads."""

    tx_bytes: int | None = None
    rx_bytes: int | None = None
    uptime: float | None = None
    connection_revision: int = 0

    @classmethod
    def from_status(cls, status: NordVPNStatus, connection_revision: int) -> Self:
        return cls(status.tx_bytes, status.rx_bytes, status.uptime, connection_revision)


class NordVPNMonitoringCoordinator(DataUpdateCoordinator[NordVPNMeasurements]):
    """Poll only RX, TX and uptime, with independent availability."""

    def __init__(self, connection: "NordVPNCoordinator") -> None:
        assert connection.config_entry is not None
        assert connection.config_entry is not None
        super().__init__(
            connection.hass,
            _LOGGER,
            name=f"{DOMAIN} monitoring",
            config_entry=connection.config_entry,
            update_interval=timedelta(seconds=connection.config_entry.options.get(CONF_POLL_INTERVAL, DEFAULT_POLL_INTERVAL)),
            always_update=False,
        )
        self.connection = connection

    async def _async_update_data(self) -> NordVPNMeasurements:
        connection = self.connection
        if not connection.last_update_success or not connection.subscription_available:
            raise UpdateFailed("State subscription is unavailable")
        current = connection.data.status
        if current.state != ConnectionState.CONNECTED:
            return NordVPNMeasurements()
        revision = connection.connection_revision
        try:
            status = await connection.client.async_get_status()
        except NordVPNError as err:
            raise UpdateFailed(str(err)) from err
        if not connection.subscription_available:
            raise UpdateFailed("State subscription is unavailable")
        # Do not apply measurements requested before a pushed tunnel transition.
        if revision != connection.connection_revision:
            return self.data
        # Status returns a full response, but no reactive fields are applied.
        # Reject measurements for a different tunnel while its push is pending.
        if status.state != current.state or status.hostname != current.hostname or status.ip != current.ip:
            return NordVPNMeasurements()
        return NordVPNMeasurements.from_status(status, revision)
