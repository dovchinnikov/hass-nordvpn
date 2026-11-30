# GPLv3; attribution terms: see NOTICE.md.

"""Private asynchronous transport for the NordVPN Linux daemon."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import aclosing

from grpc import aio

from ._daemon_models import _STATES, ConnectionState
from ._proto import nordvpn_pb2 as pb

_SUBSCRIPTION_TIMEOUT = 10.0

_COMMAND_TIMEOUT = 90.0


# Only method-specific, documented results are accepted. 3073 means a paused
# connection was successfully cancelled by Disconnect, despite its error range.
_CONNECT_RESULTS = {1001, 1002, 2000}

_CONNECT_FINAL = {1002, 2000}

_DISCONNECT_RESULTS = {1003, 1010, 2003, 3073}


class NordVPNError(Exception):
    """Base exception for the private daemon transport."""


class NordVPNConnectionError(NordVPNError):
    """A daemon RPC could not be completed."""


class NordVPNCommandError(NordVPNError):
    """The daemon rejected or did not complete a connection command."""

    def __init__(self, code: int | None = None) -> None:
        self.code = code
        super().__init__(f"Daemon returned application code {code}" if code is not None else "Daemon stream ended without a final result")


class NordVPNClient:
    """Use official gRPC and protobuf over an authenticated Unix socket."""

    def __init__(self, socket_path: str) -> None:
        self._closed = False
        self._channel = aio.insecure_channel(
            f"unix:{socket_path}",
            options=(
                ("grpc.initial_reconnect_backoff_ms", 1000),
                ("grpc.max_reconnect_backoff_ms", 5000),
            ),
        )
        self._subscribe = self._channel.unary_stream(
            "/pb.Daemon/SubscribeToStateChanges",
            request_serializer=pb.Empty.SerializeToString,
            response_deserializer=pb.AppState.FromString,
        )
        self._connect = self._channel.unary_stream(
            "/pb.Daemon/Connect",
            request_serializer=pb.ConnectRequest.SerializeToString,
            response_deserializer=pb.Payload.FromString,
        )
        self._disconnect = self._channel.unary_stream(
            "/pb.Daemon/Disconnect",
            request_serializer=pb.Empty.SerializeToString,
            response_deserializer=pb.Payload.FromString,
        )

    async def async_get_state(self) -> ConnectionState:
        """Read the subscription's initial snapshot and close it."""
        async with aclosing(self.async_states()) as states:
            return await anext(states)

    async def async_states(self) -> AsyncGenerator[ConnectionState]:
        """Yield the initial snapshot and subsequent connection state events."""
        if self._closed:
            raise NordVPNConnectionError("Daemon client is closed")
        call = self._subscribe(pb.Empty())
        events = call.__aiter__()
        try:
            # Only startup has a deadline: a healthy stream can be idle indefinitely.
            async with asyncio.timeout(_SUBSCRIPTION_TIMEOUT):
                async for event in events:
                    state = self._connection_state(event)
                    if state is not None:
                        break
                else:
                    raise NordVPNConnectionError("State subscription ended")
            yield state
            async for event in events:
                state = self._connection_state(event)
                if state is not None:
                    yield state
            raise NordVPNConnectionError("State subscription ended")
        except TimeoutError as err:
            raise NordVPNConnectionError("Timed out waiting for the initial connection state") from err
        except aio.AioRpcError as err:
            raise NordVPNConnectionError(f"State subscription failed ({err.code().name})") from err
        finally:
            if not call.done():
                call.cancel()

    @staticmethod
    def _connection_state(event: pb.AppState) -> ConnectionState | None:
        kind = event.WhichOneof("state")
        if kind == "error":
            raise NordVPNConnectionError(f"Daemon rejected state subscription (application code {event.error})")
        if kind == "connection_status":
            return _STATES.get(event.connection_status.state, ConnectionState.UNKNOWN)
        return None

    async def async_set_connected(self, connected: bool) -> None:
        """Consume and validate the entire server stream with a deadline."""
        if self._closed:
            raise NordVPNConnectionError("Daemon client is closed")
        call = (
            self._connect(pb.ConnectRequest(), timeout=_COMMAND_TIMEOUT)
            if connected
            else self._disconnect(pb.Empty(), timeout=_COMMAND_TIMEOUT)
        )
        allowed = _CONNECT_RESULTS if connected else _DISCONNECT_RESULTS
        final = _CONNECT_FINAL if connected else _DISCONNECT_RESULTS
        last_code: int | None = None
        try:
            async for response in call:
                last_code = response.type
                if last_code not in allowed:
                    raise NordVPNCommandError(last_code)
            if last_code not in final:
                raise NordVPNCommandError()
        except aio.AioRpcError as err:
            raise NordVPNConnectionError(f"Connection RPC failed ({err.code().name})") from err
        finally:
            # Also propagates task cancellation to an in-progress RPC. No local
            # cancellation is assumed to undo a command already at the daemon.
            if not call.done():
                call.cancel()

    async def async_close(self) -> None:
        """Close the channel and cancel outstanding RPCs."""
        self._closed = True
        await self._channel.close()
