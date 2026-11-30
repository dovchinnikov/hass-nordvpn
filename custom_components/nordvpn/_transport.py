# GPLv3; attribution terms: see NOTICE.md.

"""Private asynchronous transport for the NordVPN Linux daemon."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import aclosing

from grpc import aio

from ._daemon_models import (
    ConnectionState,
    NordVPNAccount,
    NordVPNAccountEvent,
    NordVPNLoginEvent,
    NordVPNSettings,
    NordVPNStatus,
    NordVPNUpdate,
    NordVPNVersion,
    NordVPNVersionEvent,
)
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
        self._status = self._channel.unary_unary(
            "/pb.Daemon/Status",
            request_serializer=pb.Empty.SerializeToString,
            response_deserializer=pb.StatusResponse.FromString,
        )
        self._settings = self._channel.unary_unary(
            "/pb.Daemon/Settings",
            request_serializer=pb.Empty.SerializeToString,
            response_deserializer=pb.SettingsResponse.FromString,
        )
        self._logged_in = self._channel.unary_unary(
            "/pb.Daemon/IsLoggedIn",
            request_serializer=pb.Empty.SerializeToString,
            response_deserializer=pb.IsLoggedInResponse.FromString,
        )
        self._account = self._channel.unary_unary(
            "/pb.Daemon/AccountInfo",
            request_serializer=pb.AccountRequest.SerializeToString,
            response_deserializer=pb.AccountResponse.FromString,
        )
        self._ping = self._channel.unary_unary(
            "/pb.Daemon/Ping",
            request_serializer=pb.Empty.SerializeToString,
            response_deserializer=pb.PingResponse.FromString,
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

    async def async_get_status(self) -> NordVPNStatus:
        """Read live counters and uptime without changing the connection."""
        if self._closed:
            raise NordVPNConnectionError("Daemon client is closed")
        try:
            response = await self._status(pb.Empty(), timeout=_SUBSCRIPTION_TIMEOUT)
        except aio.AioRpcError as err:
            raise NordVPNConnectionError(f"Status RPC failed ({err.code().name})") from err
        return NordVPNStatus.from_proto(response)

    async def async_get_settings(self) -> NordVPNSettings:
        """Read the configured protocol; later settings changes arrive by push."""
        if self._closed:
            raise NordVPNConnectionError("Daemon client is closed")
        try:
            response = await self._settings(pb.Empty(), timeout=_SUBSCRIPTION_TIMEOUT)
        except aio.AioRpcError as err:
            raise NordVPNConnectionError(f"Settings RPC failed ({err.code().name})") from err
        if response.type != 1000 or not response.HasField("data"):
            raise NordVPNConnectionError(f"Daemon rejected settings request (application code {response.type})")
        return NordVPNSettings.from_proto(response.data)

    async def async_get_login_status(self) -> bool:
        """Read login status without accessing or exposing authentication tokens."""
        if self._closed:
            raise NordVPNConnectionError("Daemon client is closed")
        try:
            response = await self._logged_in(pb.Empty(), timeout=_SUBSCRIPTION_TIMEOUT)
        except aio.AioRpcError as err:
            raise NordVPNConnectionError(f"Login status RPC failed ({err.code().name})") from err
        if response.status != 0:
            raise NordVPNConnectionError(f"Daemon rejected login status request (application code {response.status})")
        return response.is_logged_in

    async def async_get_account(self) -> NordVPNAccount:
        """Read only the account metadata fields declared in the private protocol."""
        if self._closed:
            raise NordVPNConnectionError("Daemon client is closed")
        try:
            response = await self._account(pb.AccountRequest(full=True), timeout=_SUBSCRIPTION_TIMEOUT)
        except aio.AioRpcError as err:
            raise NordVPNConnectionError(f"Account RPC failed ({err.code().name})") from err
        if response.type not in {1000, 3020}:
            raise NordVPNConnectionError(f"Daemon rejected account request (application code {response.type})")
        return NordVPNAccount.from_proto(response)

    async def async_get_version(self) -> NordVPNVersion:
        """Read the installed daemon version; outdated versions are valid results."""
        if self._closed:
            raise NordVPNConnectionError("Daemon client is closed")
        try:
            response = await self._ping(pb.Empty(), timeout=_SUBSCRIPTION_TIMEOUT)
        except aio.AioRpcError as err:
            raise NordVPNConnectionError(f"Version RPC failed ({err.code().name})") from err
        if response.type not in {1000, 3015} or min(response.major, response.minor, response.patch) < 0:
            raise NordVPNConnectionError(f"Daemon rejected version request (application code {response.type})")
        version = f"{response.major}.{response.minor}.{response.patch}"
        if response.metadata:
            version += f"+{response.metadata}"
        return NordVPNVersion(version, response.type == 3015)

    async def async_states(self) -> AsyncGenerator[ConnectionState]:
        """Yield only connection states, for read-only socket validation."""
        async with aclosing(self.async_updates()) as updates:
            async for update in updates:
                if isinstance(update, NordVPNStatus):
                    yield update.state

    async def async_updates(
        self,
    ) -> AsyncGenerator[NordVPNUpdate]:
        """Yield the initial status snapshot, then status and settings events."""
        if self._closed:
            raise NordVPNConnectionError("Daemon client is closed")
        call = self._subscribe(pb.Empty())
        events = call.__aiter__()
        try:
            # Only startup has a deadline: a healthy stream can be idle indefinitely.
            async with asyncio.timeout(_SUBSCRIPTION_TIMEOUT):
                async for event in events:
                    update = self._update(event)
                    if isinstance(update, NordVPNStatus):
                        break
                else:
                    raise NordVPNConnectionError("State subscription ended")
            yield update
            async for event in events:
                update = self._update(event)
                if update is not None:
                    yield update
            raise NordVPNConnectionError("State subscription ended")
        except TimeoutError as err:
            raise NordVPNConnectionError("Timed out waiting for the initial connection state") from err
        except aio.AioRpcError as err:
            raise NordVPNConnectionError(f"State subscription failed ({err.code().name})") from err
        finally:
            if not call.done():
                call.cancel()

    @staticmethod
    def _update(event: pb.AppState) -> NordVPNUpdate | None:
        kind = event.WhichOneof("state")
        if kind == "error":
            raise NordVPNConnectionError(f"Daemon rejected state subscription (application code {event.error})")
        if kind == "connection_status":
            return NordVPNStatus.from_proto(event.connection_status)
        if kind == "settings_change":
            return NordVPNSettings.from_proto(event.settings_change)
        if kind == "login_event" and event.login_event.type in {pb.LOGIN, pb.LOGOUT}:
            return NordVPNLoginEvent(event.login_event.type == pb.LOGIN)
        if kind == "account_modification":
            expiry = event.account_modification
            return NordVPNAccountEvent(expiry.subscription_expires_at if expiry.HasField("subscription_expires_at") else None)
        if kind == "version_health":
            return NordVPNVersionEvent()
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
