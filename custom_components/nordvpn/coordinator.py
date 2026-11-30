# GPLv3; attribution terms: see NOTICE.md.

"""Shared pushed connection state and command handling."""

import asyncio
import logging
from collections.abc import AsyncGenerator
from contextlib import aclosing, suppress

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed

from ._daemon_models import ConnectionState
from ._transport import NordVPNClient, NordVPNError
from .const import DOMAIN

_RECONNECT_INITIAL_DELAY = 1.0

_RECONNECT_MAX_DELAY = 30.0


_LOGGER = logging.getLogger(__name__)


class NordVPNCoordinator(DataUpdateCoordinator[ConnectionState]):
    """Share one state subscription between both entities."""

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
        self._states: AsyncGenerator[ConnectionState] | None = None

    async def _async_update_data(self) -> ConnectionState:
        if self._state_task is not None:
            if not self.last_update_success:
                raise UpdateFailed("State subscription is unavailable")
            return self.data
        states = self.client.async_states()
        try:
            state = await anext(states)
        except NordVPNError as err:
            raise UpdateFailed(str(err)) from err
        self._states = states
        self._state_task = self._entry.async_create_background_task(
            self.hass,
            self._async_listen(states),
            "NordVPN state subscription",
            eager_start=False,
        )
        return state

    async def _async_listen(self, states: AsyncGenerator[ConnectionState]) -> None:
        delay = _RECONNECT_INITIAL_DELAY
        while True:
            try:
                async with aclosing(states):
                    async for state in states:
                        self.async_set_updated_data(state)
                        delay = _RECONNECT_INITIAL_DELAY
            except NordVPNError as err:
                self.async_set_update_error(UpdateFailed(str(err)))
            await asyncio.sleep(delay)
            delay = min(delay * 2, _RECONNECT_MAX_DELAY)
            states = self.client.async_states()
            self._states = states

    async def async_set_connected(self, connected: bool) -> None:
        """Send a command; the subscription remains the source of entity state."""
        async with self._command_lock:
            try:
                await self.client.async_set_connected(connected)
            except NordVPNError as err:
                raise HomeAssistantError(
                    translation_domain=DOMAIN,
                    translation_key="command_failed",
                    translation_placeholders={"error": str(err)},
                ) from err

    async def async_shutdown(self) -> None:
        """Stop the listener and any pending reconnect before unloading."""
        await super().async_shutdown()
        if self._state_task is not None:
            self._state_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._state_task
            self._state_task = None
        if self._states is not None:
            await self._states.aclose()
            self._states = None
