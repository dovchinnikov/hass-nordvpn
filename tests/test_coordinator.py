# GPLv3; attribution terms: see NOTICE.md.

"""Pushed state, reconnects, command truthfulness and cancellation."""

import asyncio

import grpc
import pytest
from homeassistant.exceptions import HomeAssistantError

from custom_components.nordvpn import coordinator as coordinator_module
from custom_components.nordvpn._daemon_models import ConnectionState
from custom_components.nordvpn.coordinator import NordVPNCoordinator


async def test_external_push_with_shared_monitoring(hass, entry, client, daemon, wait_until):
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    assert coordinator.data.status.state == ConnectionState.DISCONNECTED
    assert coordinator.update_interval is None
    assert coordinator.monitoring.update_interval.total_seconds() == 1
    for state, expected in [
        (2, "connecting"),
        (3, "connected"),
        (4, "paused"),
        (1, "disconnected"),
    ]:
        daemon.push_state(state)
        await wait_until(lambda expected=expected: coordinator.data.status.state == expected)
    await coordinator.async_refresh()
    assert daemon.connection_calls.count("SubscribeToStateChanges") == 1
    assert set(daemon.connection_calls) <= {
        "SubscribeToStateChanges",
        "Settings",
        "Status",
    }
    await coordinator.async_shutdown()
    await wait_until(lambda: not daemon.subscribers)


@pytest.mark.parametrize("failure", [None, grpc.StatusCode.UNAVAILABLE])
async def test_stream_loss_and_recovery(hass, entry, client, daemon, wait_until, monkeypatch, failure):
    monkeypatch.setattr(coordinator_module, "_RECONNECT_INITIAL_DELAY", 0.02)
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    daemon.subscription_error = grpc.StatusCode.UNAVAILABLE
    daemon.publish(failure)
    await wait_until(lambda: not coordinator.last_update_success)
    await coordinator.async_refresh()
    assert not coordinator.last_update_success
    await wait_until(lambda: len(daemon.connection_calls) >= 2)
    daemon.state = 3
    daemon.subscription_error = None
    await wait_until(lambda: coordinator.last_update_success)
    assert coordinator.data.status.state == ConnectionState.CONNECTED
    assert set(daemon.connection_calls) <= {
        "SubscribeToStateChanges",
        "Settings",
        "Status",
    }
    await coordinator.async_shutdown()


async def test_daemon_restarts_on_same_socket(hass, entry, client, daemon, wait_until, monkeypatch):
    monkeypatch.setattr(coordinator_module, "_RECONNECT_INITIAL_DELAY", 0.02)
    monkeypatch.setattr(coordinator_module, "_RECONNECT_MAX_DELAY", 0.05)
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    await daemon.server.stop(0)
    await wait_until(lambda: not coordinator.last_update_success)
    daemon.state = 4
    await daemon.async_start()
    await wait_until(lambda: coordinator.last_update_success, seconds=5)
    assert coordinator.data.status.state == ConnectionState.PAUSED
    await coordinator.async_shutdown()


async def test_failed_command_preserves_actual_connection(hass, entry, client, daemon):
    daemon.state = 3
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    daemon.connect_codes = [3000]
    with pytest.raises(HomeAssistantError):
        await coordinator.async_set_connected(True)
    assert coordinator.data.status.state == ConnectionState.CONNECTED
    assert [call for call in daemon.connection_calls if call not in {"Settings", "Status"}] == [
        "SubscribeToStateChanges",
        "Connect",
    ]
    await coordinator.async_shutdown()


async def test_command_does_not_guess_state(hass, entry, client, daemon, wait_until):
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    await coordinator.async_set_connected(True)
    assert coordinator.data.status.state == ConnectionState.DISCONNECTED
    daemon.push_state(2)
    await wait_until(lambda: coordinator.data.status.state == ConnectionState.CONNECTING)
    daemon.push_state(3)
    await wait_until(lambda: coordinator.data.status.state == ConnectionState.CONNECTED)
    assert [call for call in daemon.connection_calls if call not in {"Settings", "Status"}] == [
        "SubscribeToStateChanges",
        "Connect",
    ]
    await coordinator.async_shutdown()


async def test_cancelled_command_keeps_subscription(hass, entry, client, daemon, wait_until):
    daemon.stream_delay = 60
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    task = asyncio.create_task(coordinator.async_set_connected(True))
    await daemon.started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    daemon.push_state(3)
    await wait_until(lambda: coordinator.data.status.state == ConnectionState.CONNECTED)
    assert coordinator.last_update_success
    assert [call for call in daemon.connection_calls if call not in {"Settings", "Status"}] == [
        "SubscribeToStateChanges",
        "Connect",
    ]
    await coordinator.async_shutdown()


async def test_commands_serialized(hass, entry, client, daemon):
    daemon.stream_delay = 0.01
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    await asyncio.gather(
        coordinator.async_set_connected(True),
        coordinator.async_set_connected(False),
    )
    assert [call for call in daemon.connection_calls if call not in {"Settings", "Status"}] == [
        "SubscribeToStateChanges",
        "Connect",
        "Disconnect",
    ]
    await coordinator.async_shutdown()


async def test_off_interrupts_pending_connect(hass, entry, client, daemon, wait_until):
    daemon.connect_pending = True
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    connect = asyncio.create_task(coordinator.async_set_connected(True))
    try:
        await wait_until(lambda: coordinator.data.status.state == ConnectionState.CONNECTING)
        assert not connect.done()
        await asyncio.wait_for(coordinator.async_set_connected(False), 1)
        await asyncio.wait_for(connect, 1)
        await wait_until(lambda: coordinator.data.status.state == ConnectionState.DISCONNECTED)
        assert [call for call in daemon.calls if call in {"Connect", "ConnectCancel", "Disconnect"}] == [
            "Connect",
            "ConnectCancel",
            "Disconnect",
        ]
        assert coordinator.last_update_success
    finally:
        connect.cancel()
        await asyncio.gather(connect, return_exceptions=True)
        await coordinator.async_shutdown()


@pytest.mark.parametrize("cancel_code", [1000, 2000])
async def test_off_cancels_external_connect_and_handles_finished_race(hass, entry, client, daemon, wait_until, cancel_code):
    daemon.state = 2
    daemon.cancel_code = cancel_code
    daemon.finish_state = 1
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    await coordinator.async_set_connected(False)
    await wait_until(lambda: coordinator.data.status.state == ConnectionState.DISCONNECTED)
    assert [call for call in daemon.calls if call in {"ConnectCancel", "Disconnect"}] == ["ConnectCancel", "Disconnect"]
    await coordinator.async_shutdown()


async def test_cancel_rejection_keeps_connecting(hass, entry, client, daemon):
    daemon.state = 2
    daemon.cancel_code = 3000
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    with pytest.raises(HomeAssistantError):
        await coordinator.async_set_connected(False)
    assert coordinator.data.status.state == ConnectionState.CONNECTING
    assert "Disconnect" not in daemon.calls
    await coordinator.async_shutdown()


async def test_shutdown_cancels_pending_reconnect(hass, entry, client, daemon, wait_until, monkeypatch):
    monkeypatch.setattr(coordinator_module, "_RECONNECT_INITIAL_DELAY", 60)
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    daemon.publish(None)
    await wait_until(lambda: not coordinator.last_update_success)
    task = coordinator._state_task
    await coordinator.async_shutdown()
    assert task.done()
    assert coordinator._states is None
    assert daemon.connection_calls.count("SubscribeToStateChanges") == 1
    assert set(daemon.connection_calls) <= {
        "SubscribeToStateChanges",
        "Settings",
        "Status",
    }
