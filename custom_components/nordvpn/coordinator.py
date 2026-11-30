# GPLv3; attribution terms: see NOTICE.md.

"""Keep reactive daemon state separate from polled tunnel measurements."""

import asyncio
import logging
from collections.abc import AsyncGenerator
from contextlib import aclosing, suppress
from dataclasses import dataclass, replace

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed

from ._daemon_models import (
    ConnectionState,
    NordVPNAccount,
    NordVPNAccountEvent,
    NordVPNLoginEvent,
    NordVPNSetting,
    NordVPNSettings,
    NordVPNStatus,
    NordVPNUpdate,
    NordVPNVersion,
    NordVPNVersionEvent,
)
from ._transport import NordVPNClient, NordVPNError
from .const import DOMAIN
from .monitoring import NordVPNMeasurements, NordVPNMonitoringCoordinator

_RECONNECT_INITIAL_DELAY = 1.0

_RECONNECT_MAX_DELAY = 30.0


_LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class NordVPNData:
    """Connection and configured settings received through the subscription."""

    status: NordVPNStatus
    settings: NordVPNSettings
    logged_in: bool | None = None
    account: NordVPNAccount | None = None
    version: NordVPNVersion | None = None


class NordVPNCoordinator(DataUpdateCoordinator[NordVPNData]):
    """Share one push subscription for connection state and settings."""

    def __init__(self, hass: HomeAssistant, entry: ConfigEntry, client: NordVPNClient) -> None:
        super().__init__(
            hass,
            _LOGGER,
            name=DOMAIN,
            config_entry=entry,
            always_update=False,
        )
        self.client = client
        self._entry = entry
        self._command_lock = asyncio.Lock()
        self._state_task: asyncio.Task[None] | None = None
        self._states: AsyncGenerator[NordVPNUpdate] | None = None
        self.subscription_available = False
        self.connection_revision = 0
        self.monitoring = NordVPNMonitoringCoordinator(self)
        self._monitoring_task: asyncio.Task[None] | None = None
        self._monitoring_refresh_pending = False
        self._account_task: asyncio.Task[None] | None = None
        self._version_task: asyncio.Task[None] | None = None
        self._account_refresh_pending = False
        self._version_refresh_pending = False
        self._account_revision = 0
        self._version_revision = 0

    async def _async_update_data(self) -> NordVPNData:
        if self._state_task is not None:
            if not self.subscription_available:
                raise UpdateFailed("State subscription is unavailable")
            return self.data

        updates = self.client.async_updates()
        try:
            status = await anext(updates)
            assert isinstance(status, NordVPNStatus)
            settings = await self.client.async_get_settings()
        except BaseException as err:
            await updates.aclose()
            if isinstance(err, NordVPNError):
                raise UpdateFailed(str(err)) from err
            raise
        self.subscription_available = True
        self.monitoring.async_set_updated_data(NordVPNMeasurements.from_status(status))
        self._states = updates
        self._state_task = self._entry.async_create_background_task(
            self.hass,
            self._async_listen(updates),
            "NordVPN state subscription",
            eager_start=False,
        )
        self._queue_account_refresh()
        self._queue_version_refresh()
        return NordVPNData(status, settings)

    def _async_update_monitoring(self, status: NordVPNStatus, *, snapshot: bool) -> None:
        # Subsequent connection events omit uptime. Clear the old session's
        # readings and request measurements without blocking the push listener.
        self.monitoring.async_set_updated_data(NordVPNMeasurements.from_status(status) if snapshot else NordVPNMeasurements())
        self._monitoring_refresh_pending = status.state == ConnectionState.CONNECTED
        if self._monitoring_refresh_pending and (self._monitoring_task is None or self._monitoring_task.done()):
            self._monitoring_task = self._entry.async_create_background_task(
                self.hass,
                self._async_refresh_monitoring(),
                "NordVPN tunnel measurements",
                eager_start=False,
            )

    async def _async_refresh_monitoring(self) -> None:
        while self._monitoring_refresh_pending:
            self._monitoring_refresh_pending = False
            await self.monitoring.async_refresh()

    def _queue_account_refresh(self) -> None:
        self._account_refresh_pending = True
        if self._account_task is None or self._account_task.done():
            self._account_task = self._entry.async_create_background_task(
                self.hass,
                self._async_refresh_account(),
                "NordVPN account metadata",
                eager_start=False,
            )

    def _queue_version_refresh(self) -> None:
        self._version_refresh_pending = True
        if self._version_task is None or self._version_task.done():
            self._version_task = self._entry.async_create_background_task(
                self.hass,
                self._async_refresh_version(),
                "NordVPN daemon version",
                eager_start=False,
            )

    async def _async_refresh_account(self) -> None:
        while self._account_refresh_pending:
            self._account_refresh_pending = False
            revision = self._account_revision
            try:
                logged_in = await self.client.async_get_login_status()
            except NordVPNError as err:
                _LOGGER.debug("Unable to read NordVPN login status: %s", err)
                if self.subscription_available and revision == self._account_revision:
                    self.async_set_updated_data(replace(self.data, logged_in=None, account=None))
                continue
            if not self.subscription_available or revision != self._account_revision:
                continue
            self.async_set_updated_data(replace(self.data, logged_in=logged_in, account=None))
            if not logged_in:
                continue
            try:
                account = await self.client.async_get_account()
            except NordVPNError as err:
                _LOGGER.debug("Unable to read NordVPN account metadata: %s", err)
                continue
            if self.subscription_available and revision == self._account_revision:
                self.async_set_updated_data(replace(self.data, account=account))

    async def _async_refresh_version(self) -> None:
        while self._version_refresh_pending:
            self._version_refresh_pending = False
            revision = self._version_revision
            try:
                version = await self.client.async_get_version()
            except NordVPNError as err:
                _LOGGER.debug("Unable to read NordVPN daemon version: %s", err)
                version = None
            if self.subscription_available and revision == self._version_revision:
                self.async_set_updated_data(replace(self.data, version=version))

    def _async_handle_diagnostic_event(self, update: NordVPNUpdate) -> bool:
        if isinstance(update, NordVPNLoginEvent):
            self._account_revision += 1
            self.async_set_updated_data(replace(self.data, logged_in=update.logged_in, account=None))
            self._account_refresh_pending = False
            if update.logged_in:
                self._queue_account_refresh()
            return True
        if isinstance(update, NordVPNAccountEvent):
            self._account_revision += 1
            if self.data.account is not None and update.subscription_expires_at is not None:
                account = replace(
                    self.data.account,
                    subscription_expires_at=update.subscription_expires_at or None,
                )
                self.async_set_updated_data(replace(self.data, account=account))
            self._queue_account_refresh()
            return True
        if isinstance(update, NordVPNVersionEvent):
            self._version_revision += 1
            self._queue_version_refresh()
            return True
        return False

    async def _async_listen(self, updates: AsyncGenerator[NordVPNUpdate]) -> None:
        delay = _RECONNECT_INITIAL_DELAY
        refresh_settings = False
        while True:
            try:
                async with aclosing(updates):
                    async for update in updates:
                        if self._async_handle_diagnostic_event(update):
                            continue
                        snapshot = refresh_settings
                        if isinstance(update, NordVPNStatus):
                            self.connection_revision += 1
                            settings = self.data.settings
                            if refresh_settings:
                                settings = await self.client.async_get_settings()
                                refresh_settings = False
                            data = replace(self.data, status=update, settings=settings)
                            if snapshot:
                                data = replace(data, logged_in=None, account=None, version=None)
                        else:
                            assert isinstance(update, NordVPNSettings)
                            data = replace(self.data, settings=update)
                        self.subscription_available = True
                        self.async_set_updated_data(data)
                        delay = _RECONNECT_INITIAL_DELAY
                        if isinstance(update, NordVPNStatus):
                            self._async_update_monitoring(update, snapshot=snapshot)
                            if snapshot:
                                self._queue_account_refresh()
                                self._queue_version_refresh()
            except NordVPNError as err:
                self.subscription_available = False
                self.connection_revision += 1
                self._monitoring_refresh_pending = False
                self._account_revision += 1
                self._version_revision += 1
                self._account_refresh_pending = False
                self._version_refresh_pending = False
                error = UpdateFailed(str(err))
                self.async_set_update_error(error)
                self.monitoring.async_set_update_error(error)
            await asyncio.sleep(delay)
            delay = min(delay * 2, _RECONNECT_MAX_DELAY)
            updates = self.client.async_updates()
            self._states = updates
            refresh_settings = True

    async def async_set_connected(self, connected: bool) -> None:
        """Send a command; pushed daemon state remains the source of truth."""
        async with self._command_lock:
            try:
                await self.client.async_set_connected(connected)
            except NordVPNError as err:
                raise HomeAssistantError(
                    translation_domain=DOMAIN,
                    translation_key="command_failed",
                    translation_placeholders={"error": str(err)},
                ) from err

    async def async_set_setting(self, setting: NordVPNSetting, enabled: bool) -> None:
        """Serialize settings with connection commands; leave state to push updates."""
        async with self._command_lock:
            try:
                await self.client.async_set_setting(setting, enabled)
            except NordVPNError as err:
                raise HomeAssistantError(
                    translation_domain=DOMAIN,
                    translation_key="command_failed",
                    translation_placeholders={"error": str(err)},
                ) from err

    async def async_set_protocol(self, protocol: str) -> None:
        """Serialize protocol changes with connection and setting commands."""
        async with self._command_lock:
            try:
                await self.client.async_set_protocol(protocol)
            except NordVPNError as err:
                raise HomeAssistantError(
                    translation_domain=DOMAIN,
                    translation_key="command_failed",
                    translation_placeholders={"error": str(err)},
                ) from err

    async def async_shutdown(self) -> None:
        """Stop both coordinators, the listener and pending measurement reads."""
        if self._state_task is not None:
            self._state_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._state_task
            self._state_task = None
        self._monitoring_refresh_pending = False
        if self._monitoring_task is not None:
            self._monitoring_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._monitoring_task
            self._monitoring_task = None
        self._account_refresh_pending = False
        self._version_refresh_pending = False
        for task in (self._account_task, self._version_task):
            if task is not None:
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
        self._account_task = self._version_task = None
        await self.monitoring.async_shutdown()
        await super().async_shutdown()
        if self._states is not None:
            await self._states.aclose()
            self._states = None
        self.subscription_available = False
