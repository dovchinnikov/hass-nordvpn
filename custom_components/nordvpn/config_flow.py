# GPLv3; attribution terms: see NOTICE.md.

"""UI configuration for the NordVPN socket and monitoring interval."""

from __future__ import annotations

import posixpath
from typing import Any

import voluptuous as vol
from homeassistant.config_entries import (
    ConfigEntry,
    ConfigFlow,
    ConfigFlowResult,
    OptionsFlowWithReload,
)
from homeassistant.const import UnitOfTime
from homeassistant.core import callback
from homeassistant.helpers import selector

from ._transport import NordVPNClient, NordVPNConnectionError
from .const import (
    CONF_POLL_INTERVAL,
    CONF_SOCKET_PATH,
    DEFAULT_POLL_INTERVAL,
    DEFAULT_SOCKET_PATH,
    DOMAIN,
)


def _socket_path(value: str) -> str:
    """Normalize an absolute Unix path without blocking filesystem access."""
    if not value.startswith("/") or "\x00" in value:
        raise ValueError("An absolute Unix socket path is required")
    return posixpath.normpath(value)


class NordVPNConfigFlow(ConfigFlow, domain=DOMAIN):
    """Validate the initial pushed state and prevent duplicate entries."""

    VERSION = 1

    @staticmethod
    @callback
    def async_get_options_flow(config_entry: ConfigEntry) -> NordVPNOptionsFlow:
        """Expose monitoring options through HA's native configuration UI."""
        return NordVPNOptionsFlow()

    async def _async_validate(self, socket_path: str) -> None:
        client = NordVPNClient(socket_path)
        try:
            await client.async_get_state()
        finally:
            await client.async_close()

    async def async_step_user(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        errors: dict[str, str] = {}
        value = DEFAULT_SOCKET_PATH
        if user_input is not None:
            value = user_input[CONF_SOCKET_PATH]
            try:
                socket_path = _socket_path(value)
            except ValueError:
                errors[CONF_SOCKET_PATH] = "invalid_socket_path"
            else:
                await self.async_set_unique_id(socket_path)
                self._abort_if_unique_id_configured()
                try:
                    await self._async_validate(socket_path)
                except NordVPNConnectionError:
                    errors["base"] = "cannot_connect"
                else:
                    return self.async_create_entry(title="NordVPN", data={CONF_SOCKET_PATH: socket_path})
        return self.async_show_form(
            step_id="user",
            errors=errors,
            data_schema=vol.Schema({vol.Required(CONF_SOCKET_PATH, default=value): selector.TextSelector()}),
        )

    async def async_step_reconfigure(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        entry = self._get_reconfigure_entry()
        errors: dict[str, str] = {}
        value = entry.data[CONF_SOCKET_PATH]
        if user_input is not None:
            value = user_input[CONF_SOCKET_PATH]
            try:
                socket_path = _socket_path(value)
            except ValueError:
                errors[CONF_SOCKET_PATH] = "invalid_socket_path"
            else:
                for other in self._async_current_entries():
                    if other.entry_id != entry.entry_id and other.unique_id == socket_path:
                        return self.async_abort(reason="already_configured")
                try:
                    await self._async_validate(socket_path)
                except NordVPNConnectionError:
                    errors["base"] = "cannot_connect"
                else:
                    return self.async_update_reload_and_abort(
                        entry,
                        unique_id=socket_path,
                        data_updates={CONF_SOCKET_PATH: socket_path},
                    )
        return self.async_show_form(
            step_id="reconfigure",
            errors=errors,
            data_schema=vol.Schema({vol.Required(CONF_SOCKET_PATH, default=value): selector.TextSelector()}),
        )


class NordVPNOptionsFlow(OptionsFlowWithReload):
    """Configure polling without changing the saved destination or VPN settings."""

    async def async_step_init(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        if user_input is not None:
            return self.async_create_entry(
                data={
                    **self.config_entry.options,
                    CONF_POLL_INTERVAL: user_input[CONF_POLL_INTERVAL],
                }
            )
        return self.async_show_form(
            step_id="init",
            data_schema=vol.Schema(
                {
                    vol.Required(
                        CONF_POLL_INTERVAL,
                        default=self.config_entry.options.get(CONF_POLL_INTERVAL, DEFAULT_POLL_INTERVAL),
                    ): selector.NumberSelector(
                        selector.NumberSelectorConfig(
                            min=1,
                            step=1,
                            mode=selector.NumberSelectorMode.BOX,
                            unit_of_measurement=UnitOfTime.SECONDS,
                        )
                    ),
                }
            ),
        )
