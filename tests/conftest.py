# GPLv3; attribution terms: see NOTICE.md.

"""Isolated Home Assistant and real Unix-socket gRPC test fixtures."""

import asyncio
import tempfile
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from functools import partial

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

_COUNTRY_TAGS = {
    "de": "Germany",
    "nl": "Netherlands",
    "us": "United_States",
}

_AUTO_CONNECT_GROUPS = {
    "double_vpn": pb.DOUBLE_VPN,
    "onion_over_vpn": pb.ONION_OVER_VPN,
    "dedicated_ip": pb.DEDICATED_IP,
    "dedicated_server": pb.DEDICATED_SERVER,
    "obfuscated": pb.NW_OBFUSCATED,
    "standard_vpn_servers": pb.STANDARD_VPN_SERVERS,
}


@dataclass
class FakeDaemon:
    """Simulate a configured NordVPN 6.2.0 daemon for the integration's RPCs."""

    socket_path: str
    state: int = pb.DISCONNECTED
    details: dict = field(default_factory=dict)
    protocol: int = pb.VPN_PROTOCOL_NORDLYNX
    country_names: list[str] = field(default_factory=lambda: ["United_States", "Germany", "Netherlands"])
    city_names: dict[str, list[str]] = field(
        default_factory=lambda: {
            "Netherlands": ["Rotterdam", "Amsterdam"],
            "United_States": ["New_York", "Salt_Lake_City"],
            "Germany": ["Berlin", "Frankfurt"],
        }
    )
    countries_code: int = 1000
    cities_code: int = 1000
    countries_error: grpc.StatusCode | None = None
    cities_error: grpc.StatusCode | None = None
    countries_delay: float = 0
    cities_delay: float = 0
    catalog_requests: list[tuple[str, str, int]] = field(default_factory=list)
    servers_by_protocol: dict[int, pb.ServersResponse] = field(default_factory=dict)
    group_names: list[str] = field(default_factory=lambda: ["Standard_VPN_Servers"])
    servers_error: grpc.StatusCode | None = None
    groups_error: grpc.StatusCode | None = None
    servers_delay: float = 0
    recommended_by_protocol: dict[int, pb.RecommendedServerLocation] = field(default_factory=dict)
    recommended_error: grpc.StatusCode | None = None
    recommended_release: asyncio.Event | None = None
    recent_destinations: list[pb.RecentConnectionModel] = field(default_factory=list)
    recent_error: grpc.StatusCode | None = None
    connect_requests: list[str] = field(default_factory=list)
    connect_groups: list[str] = field(default_factory=list)
    setting_values: dict = field(
        default_factory=lambda: {
            "postquantum_vpn": False,
            "real_time_protection": False,
            "auto_connect": False,
            "lan_discovery": True,
            "firewall": False,
            "kill_switch": False,
            "routing": True,
            "arp_ignore": False,
            "ech": False,
            "analytics_consent": pb.CONSENT_UNDEFINED,
            "meshnet": False,
        }
    )
    setting_requests: list[tuple[str, bytes]] = field(default_factory=list)
    setting_response: object | None = None
    setting_error: grpc.StatusCode | None = None
    setting_delay: float = 0
    apply_settings: bool = True
    auto_connect_destination: dict = field(default_factory=dict)
    auto_connect_push: bool = True
    meshnet_feature_enabled: bool = True
    meshnet_response: pb.MeshnetResponse | None = None
    protocol_requests: list[bytes] = field(default_factory=list)
    protocol_response_code: int = 1000
    protocol_error: grpc.StatusCode | None = None
    protocol_delay: float = 0
    apply_protocol: bool = True
    logged_in: bool = True
    login_status_code: int = 0
    account_code: int = 1000
    account_details: dict = field(
        default_factory=lambda: {
            "email": "owner@example.test",
            "username": "owner",
            "subscription_expires_at": "2027-12-01T00:00:00Z",
            "mfa_status": pb.ENABLED,
            "created_on": "2020-01-01T00:00:00Z",
            "dedicated_ip_status": 3020,
            "dedicated_server_status": 3020,
        }
    )
    account_delay: float = 0
    account_error: grpc.StatusCode | None = None
    login_error: grpc.StatusCode | None = None
    version_error: grpc.StatusCode | None = None
    version_delay: float = 0
    version_code: int = 1000
    version_major: int = 6
    version_minor: int = 2
    version_patch: int = 0
    version_metadata: str = ""
    settings_code: int = 1000
    status_error: grpc.StatusCode | None = None
    status_delay: float = 0
    subscription_error: grpc.StatusCode | None = None
    command_error: grpc.StatusCode | None = None
    snapshot_delay: float = 0
    stream_delay: float = 0
    initial_state: bool = True
    preamble: list[pb.AppState] = field(default_factory=list)
    connect_codes: list[int] = field(default_factory=lambda: [1001, 1002])
    disconnect_codes: list[int] = field(default_factory=lambda: [1003])
    cancel_code: int = 1000
    cancel_error: grpc.StatusCode | None = None
    connect_pending: bool = False
    connect_interrupted: asyncio.Event = field(default_factory=asyncio.Event)
    pause_code: int = 1000
    pause_error: grpc.StatusCode | None = None
    pause_delay: float = 0
    apply_pause: bool = True
    pause_requests: list[int] = field(default_factory=list)
    calls: list[str] = field(default_factory=list)
    started: asyncio.Event = field(default_factory=asyncio.Event)
    cancelled: asyncio.Event = field(default_factory=asyncio.Event)
    subscribers: set[asyncio.Queue] = field(default_factory=set)
    finish_state: int | None = None
    server: aio.Server | None = None

    async def async_start(self) -> None:
        self.server = aio.server()
        setting_handlers = {}
        for method, request_type, value_field, setting_field, response_type in (
            (
                "SetPostQuantum",
                pb.SetGenericRequest,
                "enabled",
                "postquantum_vpn",
                pb.Payload,
            ),
            (
                "SetRealTimeProtection",
                pb.SetRealTimeProtectionRequest,
                "real_time_protection",
                "real_time_protection",
                pb.SetRealTimeProtectionResponse,
            ),
            (
                "SetAutoConnect",
                pb.SetAutoconnectRequest,
                "enabled",
                "auto_connect",
                pb.Payload,
            ),
            (
                "SetLANDiscovery",
                pb.SetLANDiscoveryRequest,
                "enabled",
                "lan_discovery",
                pb.SetLANDiscoveryResponse,
            ),
            ("SetFirewall", pb.SetGenericRequest, "enabled", "firewall", pb.Payload),
            (
                "SetKillSwitch",
                pb.SetKillSwitchRequest,
                "kill_switch",
                "kill_switch",
                pb.Payload,
            ),
            ("SetRouting", pb.SetGenericRequest, "enabled", "routing", pb.Payload),
            ("SetARPIgnore", pb.SetGenericRequest, "enabled", "arp_ignore", pb.Payload),
            ("SetECH", pb.SetGenericRequest, "enabled", "ech", pb.Payload),
            (
                "SetAnalytics",
                pb.SetGenericRequest,
                "enabled",
                "analytics_consent",
                pb.Payload,
            ),
        ):
            setting_handlers[method] = grpc.unary_unary_rpc_method_handler(
                partial(self.set_setting, method, value_field, setting_field, response_type),
                request_deserializer=request_type.FromString,
                response_serializer=response_type.SerializeToString,
            )
        self.server.add_generic_rpc_handlers(
            (
                grpc.method_handlers_generic_handler(
                    "pb.Daemon",
                    {
                        **setting_handlers,
                        "SubscribeToStateChanges": grpc.unary_stream_rpc_method_handler(
                            self.subscribe,
                            request_deserializer=pb.Empty.FromString,
                            response_serializer=pb.AppState.SerializeToString,
                        ),
                        "Status": grpc.unary_unary_rpc_method_handler(
                            self.status,
                            request_deserializer=pb.Empty.FromString,
                            response_serializer=pb.StatusResponse.SerializeToString,
                        ),
                        "Settings": grpc.unary_unary_rpc_method_handler(
                            self.settings,
                            request_deserializer=pb.Empty.FromString,
                            response_serializer=pb.SettingsResponse.SerializeToString,
                        ),
                        "GetFeatureToggles": grpc.unary_unary_rpc_method_handler(
                            self.get_feature_toggles,
                            request_deserializer=pb.Empty.FromString,
                            response_serializer=pb.FeatureToggles.SerializeToString,
                        ),
                        "Countries": grpc.unary_unary_rpc_method_handler(
                            self.countries,
                            request_deserializer=pb.Empty.FromString,
                            response_serializer=pb.ServerGroupsList.SerializeToString,
                        ),
                        "Cities": grpc.unary_unary_rpc_method_handler(
                            self.cities,
                            request_deserializer=pb.CitiesRequest.FromString,
                            response_serializer=pb.ServerGroupsList.SerializeToString,
                        ),
                        "GetServers": grpc.unary_unary_rpc_method_handler(
                            self.get_servers,
                            request_deserializer=pb.Empty.FromString,
                            response_serializer=pb.ServersResponse.SerializeToString,
                        ),
                        "RecommendedServer": grpc.unary_unary_rpc_method_handler(
                            self.get_recommended_location,
                            request_deserializer=pb.Empty.FromString,
                            response_serializer=pb.RecommendedServerLocation.SerializeToString,
                        ),
                        "GetRecentConnections": grpc.unary_unary_rpc_method_handler(
                            self.get_recent_destinations,
                            request_deserializer=pb.RecentConnectionsRequest.FromString,
                            response_serializer=pb.RecentConnectionsResponse.SerializeToString,
                        ),
                        "Groups": grpc.unary_unary_rpc_method_handler(
                            self.groups,
                            request_deserializer=pb.Empty.FromString,
                            response_serializer=pb.ServerGroupsList.SerializeToString,
                        ),
                        "SetVPNProtocol": grpc.unary_unary_rpc_method_handler(
                            self.set_protocol,
                            request_deserializer=pb.SetVPNProtocolRequest.FromString,
                            response_serializer=pb.Payload.SerializeToString,
                        ),
                        "IsLoggedIn": grpc.unary_unary_rpc_method_handler(
                            self.is_logged_in,
                            request_deserializer=pb.Empty.FromString,
                            response_serializer=pb.IsLoggedInResponse.SerializeToString,
                        ),
                        "AccountInfo": grpc.unary_unary_rpc_method_handler(
                            self.account_info,
                            request_deserializer=pb.AccountRequest.FromString,
                            response_serializer=pb.AccountResponse.SerializeToString,
                        ),
                        "Ping": grpc.unary_unary_rpc_method_handler(
                            self.ping,
                            request_deserializer=pb.Empty.FromString,
                            response_serializer=pb.PingResponse.SerializeToString,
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
                        "ConnectCancel": grpc.unary_unary_rpc_method_handler(
                            self.connect_cancel,
                            request_deserializer=pb.Empty.FromString,
                            response_serializer=pb.Payload.SerializeToString,
                        ),
                        "PauseConnection": grpc.unary_unary_rpc_method_handler(
                            self.pause,
                            request_deserializer=pb.PauseRequest.FromString,
                            response_serializer=pb.Payload.SerializeToString,
                        ),
                    },
                ),
                grpc.method_handlers_generic_handler(
                    "meshpb.Meshnet",
                    {
                        method: grpc.unary_unary_rpc_method_handler(
                            partial(self.set_meshnet, method, enabled),
                            request_deserializer=pb.Empty.FromString,
                            response_serializer=pb.MeshnetResponse.SerializeToString,
                        )
                        for enabled, method in (
                            (True, "EnableMeshnet"),
                            (False, "DisableMeshnet"),
                        )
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
                yield pb.AppState(connection_status=self.status_response())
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
        self.publish(pb.AppState(connection_status=self.status_response()))

    def status_response(self):
        return pb.StatusResponse(state=self.state, **self.details)

    async def status(self, request, context):
        self.calls.append("Status")
        response = self.status_response()
        if self.status_delay:
            await asyncio.sleep(self.status_delay)
        if self.status_error:
            await context.abort(self.status_error, "test status error")
        return response

    async def settings(self, request, context):
        self.calls.append("Settings")
        return pb.SettingsResponse(type=self.settings_code, data=self.settings_data())

    async def get_feature_toggles(self, request, context):
        self.calls.append("GetFeatureToggles")
        return pb.FeatureToggles(meshnet_enabled=self.meshnet_feature_enabled)

    async def set_meshnet(self, method, enabled, request, context):
        self.calls.append(method)
        self.setting_requests.append((method, request.SerializeToString()))
        response = self.meshnet_response
        if response is None:
            response = pb.MeshnetResponse(empty=pb.Empty())
        if self.apply_settings and response.WhichOneof("response") == "empty":
            self.push_setting("meshnet", enabled)
        return response

    def settings_data(self):
        values = dict(self.setting_values)
        auto_connect = values.pop("auto_connect")
        return pb.Settings(
            vpn_protocol=self.protocol,
            auto_connect_data=pb.AutoconnectData(enabled=auto_connect, **self.auto_connect_destination),
            **values,
        )

    def push_settings(self, protocol):
        self.protocol = protocol
        self.publish(pb.AppState(settings_change=self.settings_data()))

    async def countries(self, request, context):
        self.calls.append("Countries")
        self.catalog_requests.append(("Countries", "", self.protocol))
        response = pb.ServerGroupsList(
            type=self.countries_code,
            servers=[pb.ServerGroup(name=name) for name in self.country_names],
        )
        if self.countries_delay:
            await asyncio.sleep(self.countries_delay)
        if self.countries_error:
            await context.abort(self.countries_error, "test countries error")
        return response

    async def cities(self, request, context):
        self.calls.append("Cities")
        self.catalog_requests.append(("Cities", request.country, self.protocol))
        response = pb.ServerGroupsList(
            type=self.cities_code,
            servers=[pb.ServerGroup(name=name) for name in self.city_names.get(request.country, [])],
        )
        if self.cities_delay:
            await asyncio.sleep(self.cities_delay)
        if self.cities_error:
            await context.abort(self.cities_error, "test cities error")
        return response

    async def get_servers(self, request, context):
        self.calls.append("GetServers")
        response = self.servers_by_protocol.get(self.protocol, pb.ServersResponse(servers=pb.ServersMap()))
        if self.servers_delay:
            await asyncio.sleep(self.servers_delay)
        if self.servers_error:
            await context.abort(self.servers_error, "test servers error")
        return response

    async def groups(self, request, context):
        self.calls.append("Groups")
        if self.groups_error:
            await context.abort(self.groups_error, "test groups error")
        return pb.ServerGroupsList(type=1000, servers=[pb.ServerGroup(name=name) for name in self.group_names])

    async def get_recommended_location(self, request, context):
        self.calls.append("RecommendedServer")
        response = self.recommended_by_protocol.get(self.protocol, pb.RecommendedServerLocation())
        if self.recommended_release is not None:
            await self.recommended_release.wait()
        if self.recommended_error:
            await context.abort(self.recommended_error, "test recommendation error")
        return response

    async def get_recent_destinations(self, request, context):
        self.calls.append("GetRecentConnections")
        if self.recent_error:
            await context.abort(self.recent_error, "test recent error")
        return pb.RecentConnectionsResponse(connections=self.recent_destinations)

    async def set_protocol(self, request, context):
        self.calls.append("SetVPNProtocol")
        self.protocol_requests.append(request.SerializeToString())
        self.started.set()
        try:
            if self.protocol_delay:
                await asyncio.sleep(self.protocol_delay)
            if self.protocol_error:
                await context.abort(self.protocol_error, "test protocol transport error")
            if self.apply_protocol and self.protocol_response_code == 1000:
                self.push_settings(request.vpn_protocol)
            return pb.Payload(type=self.protocol_response_code)
        except asyncio.CancelledError:
            self.cancelled.set()
            raise

    def push_setting(self, field, enabled):
        self.setting_values[field] = enabled
        if field == "auto_connect" and not enabled:
            self.auto_connect_destination.clear()
        self.publish(pb.AppState(settings_change=self.settings_data()))

    def apply_auto_connect(self, request):
        country, _, city = request.server_tag.partition(" ")
        country = _COUNTRY_TAGS.get(country.lower(), country)
        country_code = next(
            (code.upper() for code, tag in _COUNTRY_TAGS.items() if tag.lower() == country.lower()),
            "",
        )
        self.auto_connect_destination = (
            {
                "country": country.replace("_", " "),
                "country_code": country_code,
                "city": city.replace("_", " "),
                "server_group": _AUTO_CONNECT_GROUPS.get(request.server_group, pb.UNDEFINED_GROUP),
            }
            if request.enabled
            else {}
        )
        self.setting_values["auto_connect"] = request.enabled
        if self.auto_connect_push:
            self.push_settings(self.protocol)

    async def set_setting(self, method, value_field, setting_field, response_type, request, context):
        self.calls.append(method)
        self.setting_requests.append((method, request.SerializeToString()))
        self.started.set()
        try:
            if self.setting_delay:
                await asyncio.sleep(self.setting_delay)
            if self.setting_error:
                await context.abort(self.setting_error, "test setting transport error")
            response = self.setting_response
            if response is None:
                if response_type is pb.Payload:
                    response = pb.Payload(type=1000)
                elif response_type is pb.SetLANDiscoveryResponse:
                    response = pb.SetLANDiscoveryResponse(set_lan_discovery_status=0)
                else:
                    response = pb.SetRealTimeProtectionResponse(set_real_time_protection_status=0)
            if response_type is pb.Payload:
                applied = response.type == 1000
            else:
                result = response.WhichOneof("response")
                applied = result in {
                    "set_lan_discovery_status",
                    "set_real_time_protection_status",
                } and getattr(response, result) in {0, 1}
            if self.apply_settings and applied:
                enabled = getattr(request, value_field)
                if setting_field == "analytics_consent":
                    enabled = pb.CONSENT_GRANTED if enabled else pb.CONSENT_DENIED
                if setting_field == "auto_connect":
                    self.apply_auto_connect(request)
                else:
                    self.push_setting(setting_field, enabled)
            return response
        except asyncio.CancelledError:
            self.cancelled.set()
            raise

    @property
    def connection_calls(self):
        return [
            call
            for call in self.calls
            if call
            not in {
                "IsLoggedIn",
                "AccountInfo",
                "Ping",
                "Countries",
                "Cities",
                "GetServers",
                "Groups",
                "RecommendedServer",
                "GetRecentConnections",
            }
        ]

    async def is_logged_in(self, request, context):
        self.calls.append("IsLoggedIn")
        if self.login_error:
            await context.abort(self.login_error, "test login error")
        return pb.IsLoggedInResponse(is_logged_in=self.logged_in, status=self.login_status_code)

    async def account_info(self, request, context):
        assert request.full
        self.calls.append("AccountInfo")
        response = pb.AccountResponse(type=self.account_code, **self.account_details)
        if self.account_delay:
            await asyncio.sleep(self.account_delay)
        if self.account_error:
            await context.abort(self.account_error, "test account error")
        return response

    async def ping(self, request, context):
        self.calls.append("Ping")
        if self.version_delay:
            await asyncio.sleep(self.version_delay)
        if self.version_error:
            await context.abort(self.version_error, "test version error")
        return pb.PingResponse(
            type=self.version_code,
            major=self.version_major,
            minor=self.version_minor,
            patch=self.version_patch,
            metadata=self.version_metadata,
        )

    def push_login(self, logged_in):
        self.logged_in = logged_in
        self.publish(pb.AppState(login_event=pb.LoginEvent(type=pb.LOGIN if logged_in else pb.LOGOUT)))

    def push_account(self, expiry=None):
        event = pb.AccountModification()
        if expiry is not None:
            self.account_details["subscription_expires_at"] = expiry
            event.subscription_expires_at = expiry
        self.publish(pb.AppState(account_modification=event))

    def push_version(self):
        self.publish(pb.AppState(version_health=pb.VersionHealthStatus(status_code=0)))

    async def connect(self, request, context):
        self.connect_requests.append(request.server_tag)
        self.connect_groups.append(request.server_group)
        if self.connect_pending:
            self.calls.append("Connect")
            self.push_state(pb.CONNECTING)
            self.started.set()
            yield pb.Payload(type=1001)
            await self.connect_interrupted.wait()
            self.push_state(pb.DISCONNECTED)
            yield pb.Payload(type=1003)
            return
        async for response in self.command(True, context):
            yield response

    async def pause(self, request, context):
        self.calls.append("PauseConnection")
        self.pause_requests.append(request.seconds)
        self.started.set()
        try:
            if self.pause_delay:
                await asyncio.sleep(self.pause_delay)
            if self.pause_error:
                await context.abort(self.pause_error, "test pause error")
            if self.pause_code == 1000 and self.apply_pause:
                self.push_state(pb.PAUSED)
            return pb.Payload(type=self.pause_code)
        except asyncio.CancelledError:
            self.cancelled.set()
            raise

    async def connect_cancel(self, request, context):
        self.calls.append("ConnectCancel")
        if self.cancel_error:
            await context.abort(self.cancel_error, "test cancel error")
        if self.cancel_code == 1000:
            self.connect_interrupted.set()
        return pb.Payload(type=self.cancel_code)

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
