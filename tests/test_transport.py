# GPLv3; attribution terms: see NOTICE.md.

"""Verify protobuf values, application errors and real gRPC stream behavior."""

import asyncio

import grpc
import pytest

from custom_components.nordvpn import _transport
from custom_components.nordvpn._proto import nordvpn_pb2 as pb
from custom_components.nordvpn._transport import (
    NordVPNClient,
    NordVPNCommandError,
    NordVPNConnectionError,
)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (0, "unknown"),
        (1, "disconnected"),
        (2, "connecting"),
        (3, "connected"),
        (4, "paused"),
        (99, "unknown"),
    ],
)
async def test_states(client, daemon, value, expected):
    daemon.state = value
    assert await client.async_get_state() == expected
    assert daemon.calls == ["SubscribeToStateChanges"]


async def test_connect_and_disconnect_streams(client, daemon):
    await client.async_set_connected(True)
    await client.async_set_connected(False)
    assert daemon.calls == ["Connect", "Disconnect"]


@pytest.mark.parametrize("code", [1003, 1010, 2003, 3073])
async def test_disconnect_success_codes(client, daemon, code):
    daemon.disconnect_codes = [code]
    await client.async_set_connected(False)


async def test_already_connecting(client, daemon):
    daemon.connect_codes = [2000]
    await client.async_set_connected(True)


@pytest.mark.parametrize("code", [0, 3000, 3001, 3008, 3052, 3076, 9999])
async def test_application_errors(client, daemon, code):
    daemon.connect_codes = [1001, code]
    with pytest.raises(NordVPNCommandError) as error:
        await client.async_set_connected(True)
    assert error.value.code == code


@pytest.mark.parametrize("codes", [[], [1001]])
async def test_missing_terminal_result(client, daemon, codes):
    daemon.connect_codes = codes
    with pytest.raises(NordVPNCommandError, match="without a final result"):
        await client.async_set_connected(True)


async def test_disconnect_rejected(client, daemon):
    daemon.disconnect_codes = [3000]
    with pytest.raises(NordVPNCommandError):
        await client.async_set_connected(False)


async def test_cancelled_connect_is_normal_completion(client, daemon):
    daemon.connect_codes = [1001, 1003]
    await client.async_set_connected(True)


@pytest.mark.parametrize("code", [1000, 2000])
async def test_cancel_connect_results(client, daemon, code):
    daemon.cancel_code = code
    await client.async_cancel_connect()
    assert daemon.calls == ["ConnectCancel"]


@pytest.mark.parametrize("code", [0, 1001, 1003, 3000, 3001, 9999])
async def test_cancel_connect_rejected(client, daemon, code):
    daemon.cancel_code = code
    with pytest.raises(NordVPNCommandError) as error:
        await client.async_cancel_connect()
    assert error.value.code == code


async def test_cancel_connect_transport_error(client, daemon):
    daemon.cancel_error = grpc.StatusCode.UNAVAILABLE
    with pytest.raises(NordVPNConnectionError, match="ConnectCancel.*UNAVAILABLE"):
        await client.async_cancel_connect()


async def test_cancel_connect_closed_client(client):
    await client.async_close()
    with pytest.raises(NordVPNConnectionError, match="closed"):
        await client.async_cancel_connect()


@pytest.mark.parametrize("status", [grpc.StatusCode.PERMISSION_DENIED, grpc.StatusCode.UNAVAILABLE])
async def test_subscription_transport_errors(client, daemon, status):
    daemon.subscription_error = status
    with pytest.raises(NordVPNConnectionError, match=status.name):
        await client.async_get_state()


async def test_error_after_success_payload(client, daemon):
    daemon.command_error = grpc.StatusCode.INTERNAL
    with pytest.raises(NordVPNConnectionError, match="INTERNAL"):
        await client.async_set_connected(True)


async def test_command_deadline_cancels_stream(client, daemon, monkeypatch):
    monkeypatch.setattr(_transport, "_COMMAND_TIMEOUT", 0.02)
    daemon.stream_delay = 60
    with pytest.raises(NordVPNConnectionError, match="DEADLINE_EXCEEDED"):
        await client.async_set_connected(False)
    await asyncio.wait_for(daemon.cancelled.wait(), 1)


async def test_initial_snapshot_deadline(client, daemon, monkeypatch):
    monkeypatch.setattr(_transport, "_SUBSCRIPTION_TIMEOUT", 0.02)
    daemon.snapshot_delay = 60
    with pytest.raises(NordVPNConnectionError, match="initial connection state"):
        await client.async_get_state()


async def test_task_cancellation_reaches_daemon(client, daemon):
    daemon.stream_delay = 60
    task = asyncio.create_task(client.async_set_connected(True))
    await asyncio.wait_for(daemon.started.wait(), 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.wait_for(daemon.cancelled.wait(), 1)


async def test_missing_socket():
    client = NordVPNClient("/tmp/nordvpn-test-missing/daemon.sock")
    try:
        with pytest.raises(NordVPNConnectionError):
            await client.async_get_state()
    finally:
        await client.async_close()


async def test_closed_client(client):
    await client.async_close()
    with pytest.raises(NordVPNConnectionError, match="closed"):
        await client.async_get_state()
    with pytest.raises(NordVPNConnectionError, match="closed"):
        await client.async_set_connected(True)


async def test_push_stream_initial_snapshot_and_updates(client, daemon):
    states = client.async_states()
    try:
        assert await anext(states) == "disconnected"
        daemon.push_state(2)
        assert await anext(states) == "connecting"
        daemon.push_state(3)
        assert await anext(states) == "connected"
    finally:
        await states.aclose()
    assert daemon.calls == ["SubscribeToStateChanges"]


async def test_healthy_idle_stream_has_no_deadline(client, daemon, monkeypatch):
    monkeypatch.setattr(_transport, "_SUBSCRIPTION_TIMEOUT", 0.03)
    states = client.async_states()
    try:
        assert await anext(states) == "disconnected"
        pending = asyncio.create_task(anext(states))
        await asyncio.sleep(0.06)
        assert not pending.done()
        daemon.push_state(4)
        assert await asyncio.wait_for(pending, 1) == "paused"
    finally:
        await states.aclose()
    assert daemon.calls == ["SubscribeToStateChanges"]


async def test_ignores_unrelated_events(client, daemon):
    daemon.preamble = [pb.AppState.FromString(b"\x1a\x00")]
    states = client.async_states()
    try:
        assert await anext(states) == "disconnected"
        daemon.publish(pb.AppState.FromString(b"\x22\x00"))
        daemon.push_state(99)
        assert await anext(states) == "unknown"
    finally:
        await states.aclose()


@pytest.mark.parametrize("code", [0, 99])
async def test_state_application_errors(client, daemon, code):
    daemon.preamble = [pb.AppState(error=code)]
    with pytest.raises(NordVPNConnectionError, match=f"application code {code}"):
        await client.async_get_state()


async def test_missing_initial_snapshot(client, daemon, monkeypatch):
    monkeypatch.setattr(_transport, "_SUBSCRIPTION_TIMEOUT", 0.02)
    daemon.initial_state = False
    with pytest.raises(NordVPNConnectionError, match="initial connection state"):
        await client.async_get_state()


@pytest.mark.parametrize("event", [None, grpc.StatusCode.UNAVAILABLE])
async def test_subscription_termination(client, daemon, event):
    states = client.async_states()
    try:
        assert await anext(states) == "disconnected"
        daemon.publish(event)
        with pytest.raises(NordVPNConnectionError):
            await anext(states)
    finally:
        await states.aclose()
