# GPLv3; attribution terms: see NOTICE.md.

"""Native config flow validation without changing the VPN."""

from pathlib import Path
from unittest.mock import patch

import grpc
import pytest
from homeassistant.config_entries import SOURCE_USER
from homeassistant.data_entry_flow import AbortFlow, FlowResultType

from custom_components.nordvpn.config_flow import NordVPNConfigFlow
from custom_components.nordvpn.const import CONF_POLL_INTERVAL, CONF_SOCKET_PATH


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


async def test_polling_options_reload_preserves_destination(hass, daemon, wait_until):
    result = await hass.config_entries.flow.async_init(
        "nordvpn",
        context={"source": SOURCE_USER},
        data={CONF_SOCKET_PATH: daemon.socket_path},
    )
    await hass.async_block_till_done()
    entry = result["result"]
    coordinator = entry.runtime_data
    assert coordinator.monitoring.update_interval.total_seconds() == 1
    assert coordinator.update_interval is None
    await wait_until(lambda: coordinator.data.locations is not None)
    await coordinator.async_select_location("Netherlands", city=False)
    await wait_until(lambda: coordinator.data.locations.city_country == "Netherlands" and coordinator.data.locations.cities is not None)
    await coordinator.async_select_location("Rotterdam", city=True)

    form = await hass.config_entries.options.async_init(entry.entry_id)
    assert form["type"] == FlowResultType.FORM
    assert form["data_schema"]({}) == {CONF_SOCKET_PATH: daemon.socket_path, CONF_POLL_INTERVAL: 1}
    # Native form validation enforces the lower bound without saving/reloading.
    import voluptuous as vol

    for value in (0, -1, 0.5):
        with pytest.raises(vol.Invalid):
            form["data_schema"]({CONF_POLL_INTERVAL: value})
    original_task = coordinator._state_task
    result = await hass.config_entries.options.async_configure(form["flow_id"], {CONF_POLL_INTERVAL: 5})
    assert result["type"] == FlowResultType.CREATE_ENTRY
    await hass.async_block_till_done()
    assert original_task.done()
    assert entry.runtime_data is not coordinator
    assert entry.runtime_data.monitoring.update_interval.total_seconds() == 5
    assert dict(entry.options) == {
        "country": "Netherlands",
        "city": "Rotterdam",
        CONF_POLL_INTERVAL: 5,
    }
    await wait_until(lambda: entry.runtime_data.data.locations is not None and entry.runtime_data.data.locations.cities is not None)
    assert hass.states.get("select.nordvpn_country").state == "Netherlands"
    assert hass.states.get("select.nordvpn_city").state == "Rotterdam"

    # Destination updates preserve polling options and do not reload the entry.
    coordinator = entry.runtime_data
    await coordinator.async_select_location("Automatic", city=True)
    await hass.async_block_till_done()
    assert entry.runtime_data is coordinator
    assert entry.options[CONF_POLL_INTERVAL] == 5
    assert coordinator.monitoring.update_interval.total_seconds() == 5
    assert daemon.connection_calls == [
        "SubscribeToStateChanges",  # Initial socket validation.
        "SubscribeToStateChanges",
        "Settings",
        "SubscribeToStateChanges",  # Options reload.
        "Settings",
    ]
    form = await hass.config_entries.options.async_init(entry.entry_id)
    assert form["data_schema"]({}) == {CONF_SOCKET_PATH: daemon.socket_path, CONF_POLL_INTERVAL: 5}
    # Resaving unchanged options does not reload the integration.
    result = await hass.config_entries.options.async_configure(form["flow_id"], {CONF_POLL_INTERVAL: 5})
    await hass.async_block_till_done()
    assert entry.runtime_data is coordinator
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_options_save_socket_and_polling_together_after_validation(hass, daemon):
    setup = await hass.config_entries.flow.async_init(
        "nordvpn",
        context={"source": SOURCE_USER},
        data={CONF_SOCKET_PATH: daemon.socket_path},
    )
    await hass.async_block_till_done()
    entry = setup["result"]
    coordinator = entry.runtime_data
    socket_dir = Path(daemon.socket_path).parent
    form = await hass.config_entries.options.async_init(entry.entry_id)
    edits = {CONF_SOCKET_PATH: str(socket_dir / "missing.sock"), CONF_POLL_INTERVAL: 7}
    result = await hass.config_entries.options.async_configure(form["flow_id"], edits)
    assert result["errors"] == {CONF_SOCKET_PATH: "cannot_connect"}
    assert entry.data == {CONF_SOCKET_PATH: daemon.socket_path}
    assert entry.options == {}
    assert entry.runtime_data is coordinator

    new_daemon = type(daemon)(str(socket_dir / "alternate.sock"))
    await new_daemon.async_start()
    try:
        edits[CONF_SOCKET_PATH] = new_daemon.socket_path
        result = await hass.config_entries.options.async_configure(form["flow_id"], edits)
        assert result["type"] == FlowResultType.CREATE_ENTRY
        await hass.async_block_till_done()
        assert entry.data == {CONF_SOCKET_PATH: new_daemon.socket_path}
        assert entry.unique_id == new_daemon.socket_path
        assert entry.options == {CONF_POLL_INTERVAL: 7}
        assert entry.runtime_data is not coordinator
        assert entry.runtime_data.monitoring.update_interval.total_seconds() == 7
        assert await hass.config_entries.async_unload(entry.entry_id)
    finally:
        await new_daemon.server.stop(0)
        await new_daemon.server.wait_for_termination()
