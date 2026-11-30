# GPLv3; attribution terms: see NOTICE.md.

"""Connection controls and monitoring share a stable software device."""

import pytest

from custom_components.nordvpn._daemon_models import (
    ConnectionState,
    NordVPNSettings,
    NordVPNStatus,
)
from custom_components.nordvpn.coordinator import NordVPNCoordinator, NordVPNData
from custom_components.nordvpn.sensor import SENSORS, NordVPNSensor
from custom_components.nordvpn.switch import NordVPNConnectionSwitch


@pytest.mark.parametrize(
    ("state", "is_on"),
    [
        ("disconnected", False),
        ("connecting", False),
        ("connected", True),
        ("paused", False),
        ("unknown", None),
    ],
)
async def test_entities_states_and_identity(hass, entry, client, state, is_on):
    coordinator = NordVPNCoordinator(hass, entry, client)
    coordinator.async_set_updated_data(NordVPNData(NordVPNStatus(ConnectionState(state)), NordVPNSettings("NordLynx")))
    switch = NordVPNConnectionSwitch(coordinator)
    sensor = NordVPNSensor(coordinator, next(item for item in SENSORS if item.key == "status"))
    assert switch.is_on is is_on
    assert sensor.native_value == state
    assert switch.device_info == sensor.device_info
    assert switch.device_info["identifiers"] == {("nordvpn", entry.entry_id)}
    assert switch.unique_id == f"{entry.entry_id}_connection"
    assert sensor.unique_id == f"{entry.entry_id}_status"
    assert sensor.device_class == "enum"
    assert set(sensor.options) == set(ConnectionState) - {ConnectionState.UNKNOWN}
    assert switch.available
    assert sensor.available is (state != "unknown")
    coordinator.last_update_success = False
    assert not switch.available and not sensor.available
    await coordinator.async_shutdown()


async def test_switch_commands_receive_pushed_state(hass, entry, client, daemon, wait_until):
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    switch = NordVPNConnectionSwitch(coordinator)
    daemon.finish_state = 3
    await switch.async_turn_on()
    await wait_until(lambda: switch.is_on)
    daemon.finish_state = 1
    await switch.async_turn_off()
    await wait_until(lambda: not switch.is_on)
    assert [call for call in daemon.connection_calls if call not in {"Settings", "Status"}] == [
        "SubscribeToStateChanges",
        "Connect",
        "Disconnect",
    ]
    await coordinator.async_shutdown()
