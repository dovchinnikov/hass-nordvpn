# GPLv3; attribution terms: see NOTICE.md.

"""Isolated Home Assistant and real Unix-socket gRPC test fixtures."""

import asyncio
import tempfile
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field

import grpc
import pytest
from grpc import aio
from homeassistant import config_entries, loader
from homeassistant.core import HomeAssistant
from homeassistant.helpers import (
    area_registry,
    device_registry,
    entity_registry,
    frame,
    issue_registry,
)

from custom_components.nordvpn._proto import nordvpn_pb2 as pb
from custom_components.nordvpn._transport import NordVPNClient
from custom_components.nordvpn.const import CONF_SOCKET_PATH, DOMAIN


@dataclass
class FakeDaemon:
    """Serve command RPCs and pushed events; no Status RPC is registered."""

    socket_path: str
    state: int = pb.DISCONNECTED
    subscription_error: grpc.StatusCode | None = None
    command_error: grpc.StatusCode | None = None
    snapshot_delay: float = 0
    stream_delay: float = 0
    initial_state: bool = True
    preamble: list[pb.AppState] = field(default_factory=list)
    connect_codes: list[int] = field(default_factory=lambda: [1001, 1002])
    disconnect_codes: list[int] = field(default_factory=lambda: [1003])
    calls: list[str] = field(default_factory=list)
    started: asyncio.Event = field(default_factory=asyncio.Event)
    cancelled: asyncio.Event = field(default_factory=asyncio.Event)
    subscribers: set[asyncio.Queue] = field(default_factory=set)
    finish_state: int | None = None
    server: aio.Server | None = None

    async def async_start(self) -> None:
        self.server = aio.server()
        self.server.add_generic_rpc_handlers(
            (
                grpc.method_handlers_generic_handler(
                    "pb.Daemon",
                    {
                        "SubscribeToStateChanges": grpc.unary_stream_rpc_method_handler(
                            self.subscribe,
                            request_deserializer=pb.Empty.FromString,
                            response_serializer=pb.AppState.SerializeToString,
                        ),
                        "Connect": grpc.unary_stream_rpc_method_handler(
                            self.connect,
                            request_deserializer=pb.ConnectRequest.FromString,
                            response_serializer=pb.Payload.SerializeToString,
                        ),
                        "Disconnect": grpc.unary_stream_rpc_method_handler(
                            self.disconnect,
                            request_deserializer=pb.Empty.FromString,
                            response_serializer=pb.Payload.SerializeToString,
                        ),
                    },
                ),
            )
        )
        assert self.server.add_insecure_port(f"unix:{self.socket_path}")
        await self.server.start()

    async def subscribe(self, request, context):
        self.calls.append("SubscribeToStateChanges")
        if self.subscription_error:
            await context.abort(self.subscription_error, "test subscription error")
        queue = asyncio.Queue()
        self.subscribers.add(queue)
        try:
            if self.snapshot_delay:
                await asyncio.sleep(self.snapshot_delay)
            for event in self.preamble:
                yield event
            if self.initial_state:
                yield pb.AppState(connection_status=pb.StatusResponse(state=self.state))
            while True:
                event = await queue.get()
                if event is None:
                    return
                if isinstance(event, grpc.StatusCode):
                    await context.abort(event, "test subscription dropped")
                yield event
        finally:
            self.subscribers.discard(queue)

    def publish(self, event: pb.AppState | grpc.StatusCode | None) -> None:
        for queue in self.subscribers:
            queue.put_nowait(event)

    def push_state(self, state: int) -> None:
        self.state = state
        self.publish(pb.AppState(connection_status=pb.StatusResponse(state=state)))

    async def connect(self, request, context):
        assert request.server_tag == request.server_group == ""
        async for response in self.command(True, context):
            yield response

    async def disconnect(self, request, context):
        async for response in self.command(False, context):
            yield response

    async def command(self, connected, context):
        self.calls.append("Connect" if connected else "Disconnect")
        self.started.set()
        try:
            codes = self.connect_codes if connected else self.disconnect_codes
            for code in codes:
                if self.stream_delay:
                    await asyncio.sleep(self.stream_delay)
                yield pb.Payload(type=code)
            if self.command_error:
                await context.abort(self.command_error, "test stream transport error")
            if self.finish_state is not None:
                self.push_state(self.finish_state)
        except asyncio.CancelledError:
            self.cancelled.set()
            raise


@pytest.fixture
async def daemon():
    # macOS also has a short Unix socket pathname limit.
    with tempfile.TemporaryDirectory(prefix="nv-", dir="/tmp") as directory:
        fake = FakeDaemon(f"{directory}/daemon.sock")
        await fake.async_start()
        yield fake
        await fake.server.stop(0)
        await fake.server.wait_for_termination()


@pytest.fixture
async def client(daemon):
    client = NordVPNClient(daemon.socket_path)
    yield client
    await client.async_close()


@pytest.fixture
def wait_until():
    async def wait_for(predicate: Callable[[], bool], seconds: float = 2) -> None:
        async with asyncio.timeout(seconds):
            while not predicate():
                await asyncio.sleep(0.001)

    return wait_for


@pytest.fixture
async def hass(tmp_path) -> AsyncIterator[HomeAssistant]:
    hass = HomeAssistant(str(tmp_path))
    loader.async_setup(hass)
    frame.async_setup(hass)
    hass.config_entries = config_entries.ConfigEntries(hass, {})
    await hass.config_entries.async_initialize()
    await area_registry.async_load(hass, load_empty=True)
    device_registry.async_setup(hass)
    await device_registry.async_load(hass, load_empty=True)
    await entity_registry.async_load(hass, load_empty=True)
    await issue_registry.async_load(hass)
    yield hass
    await hass.async_stop(force=True)


@pytest.fixture
def entry(daemon):
    return config_entries.ConfigEntry(
        domain=DOMAIN,
        title="NordVPN",
        data={CONF_SOCKET_PATH: daemon.socket_path},
        unique_id=daemon.socket_path,
        source=config_entries.SOURCE_USER,
        version=1,
        minor_version=1,
        options={},
        discovery_keys={},
        subentries_data=None,
    )
