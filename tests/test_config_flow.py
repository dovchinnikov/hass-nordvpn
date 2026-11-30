# GPLv3; attribution terms: see NOTICE.md.

"""Native config flow validation without changing the VPN."""

from unittest.mock import patch

import grpc
import pytest
from homeassistant.config_entries import SOURCE_USER
from homeassistant.data_entry_flow import AbortFlow, FlowResultType

from custom_components.nordvpn.config_flow import NordVPNConfigFlow
from custom_components.nordvpn.const import CONF_SOCKET_PATH


def flow(hass):
    result = NordVPNConfigFlow()
    result.handler = "nordvpn"
    result.hass = hass
    result.context = {"source": SOURCE_USER}
    return result


async def test_form(hass):
    result = await flow(hass).async_step_user()
    assert result["type"] == FlowResultType.FORM
    assert result["errors"] == {}


async def test_validate_read_only(hass, daemon):
    result = await flow(hass).async_step_user({CONF_SOCKET_PATH: daemon.socket_path})
    assert result["type"] == FlowResultType.CREATE_ENTRY
    assert result["data"] == {CONF_SOCKET_PATH: daemon.socket_path}
    assert daemon.calls == ["SubscribeToStateChanges"]


@pytest.mark.parametrize("path", ["relative.sock", "", "/tmp/bad\x00.sock"])
async def test_invalid_path(hass, path):
    result = await flow(hass).async_step_user({CONF_SOCKET_PATH: path})
    assert result["errors"] == {CONF_SOCKET_PATH: "invalid_socket_path"}


async def test_cannot_connect(hass, daemon):
    daemon.subscription_error = grpc.StatusCode.PERMISSION_DENIED
    result = await flow(hass).async_step_user({CONF_SOCKET_PATH: daemon.socket_path})
    assert result["errors"] == {"base": "cannot_connect"}


async def test_duplicate(hass, entry):
    hass.config_entries._entries[entry.entry_id] = entry
    with pytest.raises(AbortFlow) as error:
        await flow(hass).async_step_user({CONF_SOCKET_PATH: entry.unique_id})
    assert error.value.reason == "already_configured"


async def test_reconfigure_read_only_preserves_entry_id(hass, entry, daemon):
    hass.config_entries._entries[entry.entry_id] = entry
    original_id = entry.entry_id
    instance = flow(hass)
    instance.context = {"source": "reconfigure", "entry_id": entry.entry_id}
    with patch.object(hass.config_entries, "async_schedule_reload") as reload:
        result = await instance.async_step_reconfigure({CONF_SOCKET_PATH: daemon.socket_path})
    assert result["type"] == FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert entry.entry_id == original_id
    reload.assert_called_once_with(original_id)
    assert daemon.calls == ["SubscribeToStateChanges"]


async def test_reconfigure_form_and_invalid_path(hass, entry):
    hass.config_entries._entries[entry.entry_id] = entry
    instance = flow(hass)
    instance.context = {"source": "reconfigure", "entry_id": entry.entry_id}
    result = await instance.async_step_reconfigure()
    assert result["type"] == FlowResultType.FORM
    result = await instance.async_step_reconfigure({CONF_SOCKET_PATH: "relative"})
    assert result["errors"] == {CONF_SOCKET_PATH: "invalid_socket_path"}


async def test_reconfigure_connection_failure_retains_config(hass, entry, daemon):
    hass.config_entries._entries[entry.entry_id] = entry
    instance = flow(hass)
    instance.context = {"source": "reconfigure", "entry_id": entry.entry_id}
    daemon.subscription_error = grpc.StatusCode.UNAVAILABLE
    result = await instance.async_step_reconfigure({CONF_SOCKET_PATH: daemon.socket_path})
    assert result["errors"] == {"base": "cannot_connect"}
    assert entry.data[CONF_SOCKET_PATH] == daemon.socket_path


async def test_reconfigure_duplicate(hass, entry, daemon):
    from copy import copy

    other = copy(entry)
    object.__setattr__(other, "entry_id", "another_entry")
    hass.config_entries._entries[entry.entry_id] = entry
    hass.config_entries._entries[other.entry_id] = other
    instance = flow(hass)
    instance.context = {"source": "reconfigure", "entry_id": entry.entry_id}
    result = await instance.async_step_reconfigure({CONF_SOCKET_PATH: daemon.socket_path})
    assert result["type"] == FlowResultType.ABORT
    assert result["reason"] == "already_configured"
    assert daemon.calls == []


async def test_normalizes_socket_path(hass, daemon):
    socket_path = daemon.socket_path.replace("/daemon.sock", "/sub/../daemon.sock")
    result = await flow(hass).async_step_user({CONF_SOCKET_PATH: socket_path})
    assert result["data"][CONF_SOCKET_PATH] == daemon.socket_path
