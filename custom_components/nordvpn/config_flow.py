# GPLv3; attribution terms: see NOTICE.md.

"""UI configuration and read-only account details for NordVPN."""

from __future__ import annotations

import posixpath
from html import escape
from typing import Any

import voluptuous as vol
from homeassistant.config_entries import (
    ConfigEntry,
    ConfigFlow,
    ConfigFlowResult,
    OptionsFlow,
)
from homeassistant.const import UnitOfTime
from homeassistant.core import callback
from homeassistant.helpers import selector, translation

from ._transport import NordVPNClient, NordVPNConnectionError
from .const import (
    CONF_POLL_INTERVAL,
    CONF_SOCKET_PATH,
    DEFAULT_POLL_INTERVAL,
    DEFAULT_SOCKET_PATH,
    DOMAIN,
)

_ACCOUNT_DETAIL_FIELDS = (
    "email",
    "username",
    "mfa_status",
    "created_on",
    "subscription_status",
    "subscription_expires_at",
    "dedicated_ip_status",
    "dedicated_ip_expires_at",
    "dedicated_server_status",
    "dedicated_server_expires_at",
)


def _socket_path(value: str) -> str:
    """Normalize an absolute Unix path without blocking filesystem access."""
    if not value.startswith("/") or "\x00" in value:
        raise ValueError("An absolute Unix socket path is required")
    return posixpath.normpath(value)


async def _async_validate_socket(socket_path: str) -> None:
    client = NordVPNClient(socket_path)
    try:
        await client.async_get_state()
    finally:
        await client.async_close()


class NordVPNConfigFlow(ConfigFlow, domain=DOMAIN):
    """Validate the initial pushed state and prevent duplicate entries."""

    VERSION = 1

    @staticmethod
    @callback
    def async_get_options_flow(config_entry: ConfigEntry) -> NordVPNOptionsFlow:
        """Expose settings and account details through HA's options UI."""
        return NordVPNOptionsFlow()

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
                    await _async_validate_socket(socket_path)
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
                    await _async_validate_socket(socket_path)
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


class NordVPNOptionsFlow(OptionsFlow):
    """Configure the socket and polling alongside read-only account details."""

    async def async_step_init(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        entry = self.config_entry
        socket_input = entry.data[CONF_SOCKET_PATH]
        poll_interval = entry.options.get(CONF_POLL_INTERVAL, DEFAULT_POLL_INTERVAL)
        errors: dict[str, str] = {}
        if user_input is not None:
            socket_input = user_input[CONF_SOCKET_PATH]
            poll_interval = user_input[CONF_POLL_INTERVAL]
            try:
                socket_path = _socket_path(socket_input)
            except ValueError:
                errors[CONF_SOCKET_PATH] = "invalid_socket_path"
            else:
                if socket_path != entry.data[CONF_SOCKET_PATH] and (error := await self._async_socket_error(socket_path)):
                    errors[CONF_SOCKET_PATH] = error
                if not errors:
                    options = {**entry.options, CONF_POLL_INTERVAL: poll_interval}
                    unique_id = socket_path if socket_path != entry.data[CONF_SOCKET_PATH] else entry.unique_id
                    if self.hass.config_entries.async_update_entry(
                        entry,
                        data={**entry.data, CONF_SOCKET_PATH: socket_path},
                        options=options,
                        unique_id=unique_id,
                    ):
                        self.hass.config_entries.async_schedule_reload(entry.entry_id)
                    return self.async_create_entry(data=options)
        return self.async_show_form(
            step_id="init",
            errors=errors,
            data_schema=vol.Schema(
                {
                    vol.Required(CONF_SOCKET_PATH, default=socket_input): selector.TextSelector(),
                    vol.Required(CONF_POLL_INTERVAL, default=poll_interval): selector.NumberSelector(
                        selector.NumberSelectorConfig(
                            min=1,
                            step=1,
                            mode=selector.NumberSelectorMode.BOX,
                            unit_of_measurement=UnitOfTime.SECONDS,
                        )
                    ),
                }
            ),
            description_placeholders={"account_details": await self._async_account_details()},
        )

    async def _async_socket_error(self, socket_path: str) -> str | None:
        try:
            await _async_validate_socket(socket_path)
        except NordVPNConnectionError:
            return "cannot_connect"
        # Check after validation so another flow cannot claim the socket during the read.
        other = self.hass.config_entries.async_entry_for_domain_unique_id(DOMAIN, socket_path)
        if other is not None and other is not self.config_entry:
            return "already_configured"
        return None

    async def _async_account_details(self) -> str:
        labels = await translation.async_get_translations(self.hass, self.hass.config.language, "options", {DOMAIN})
        coordinator = getattr(self.config_entry, "runtime_data", None)
        account = None
        if coordinator is not None and coordinator.last_update_success and coordinator.data.logged_in:
            account = coordinator.data.account
        label_prefix = f"component.{DOMAIN}.options.step.init.sections.account"
        title = escape(labels[f"{label_prefix}.name"])
        rows = []
        for field in _ACCOUNT_DETAIL_FIELDS:
            label = escape(labels[f"{label_prefix}.data.{field}"])
            value = " ".join((getattr(account, field, None) or "—").splitlines())
            rows.append(f"{label}: {escape(value)}")
        return f"<details open><summary><strong>{title}</strong></summary><div>{'<br>'.join(rows)}</div></details>"
