# GPLv3; attribution terms: see NOTICE.md.

"""Private asynchronous transport for the NordVPN Linux daemon."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import aclosing

from google.protobuf.message import Message
from grpc import aio

from ._daemon_models import (
    CATALOG_GROUPS,
    VPN_PROTOCOL_IDS,
    ConnectionState,
    NordVPNAccount,
    NordVPNAccountEvent,
    NordVPNLocation,
    NordVPNLoginEvent,
    NordVPNRecentDestination,
    NordVPNRecommendedLocation,
    NordVPNReconnectFailed,
    NordVPNServer,
    NordVPNServerGroup,
    NordVPNServerListEvent,
    NordVPNSetting,
    NordVPNSettings,
    NordVPNStatus,
    NordVPNUpdate,
    NordVPNVersion,
    NordVPNVersionEvent,
)
from ._proto import nordvpn_pb2 as pb
from .const import PAUSE_TIMEOUT_OPTIONS

_SUBSCRIPTION_TIMEOUT = 10.0

_COMMAND_TIMEOUT = 90.0

_PROTOCOL_ERRORS = {
    3004: "Unable to save the VPN protocol configuration",
    3049: "Post-quantum VPN requires NordLynx; disable it before selecting another protocol",
    3050: "This VPN protocol is unavailable in the installed NordVPN build",
    3081: "This VPN protocol is incompatible with the auto-connect destination",
}

_PAUSE_ERRORS = {
    2000: "VPN must be connected and not already paused",
    3058: "Cannot pause a Meshnet exit-node connection",
}

# Each method has its own wire format. The last item identifies a oneof success
# field; Payload responses instead use application codes 1000 and 2000.
_SETTING_COMMANDS = {
    NordVPNSetting.POST_QUANTUM: (
        "SetPostQuantum",
        pb.SetGenericRequest,
        "enabled",
        pb.Payload,
        None,
    ),
    NordVPNSetting.REAL_TIME_PROTECTION: (
        "SetRealTimeProtection",
        pb.SetRealTimeProtectionRequest,
        "real_time_protection",
        pb.SetRealTimeProtectionResponse,
        "set_real_time_protection_status",
    ),
    NordVPNSetting.AUTO_CONNECT: (
        "SetAutoConnect",
        pb.SetAutoconnectRequest,
        "enabled",
        pb.Payload,
        None,
    ),
    NordVPNSetting.LAN_DISCOVERY: (
        "SetLANDiscovery",
        pb.SetLANDiscoveryRequest,
        "enabled",
        pb.SetLANDiscoveryResponse,
        "set_lan_discovery_status",
    ),
    NordVPNSetting.FIREWALL: (
        "SetFirewall",
        pb.SetGenericRequest,
        "enabled",
        pb.Payload,
        None,
    ),
    NordVPNSetting.KILL_SWITCH: (
        "SetKillSwitch",
        pb.SetKillSwitchRequest,
        "kill_switch",
        pb.Payload,
        None,
    ),
    NordVPNSetting.ROUTING: (
        "SetRouting",
        pb.SetGenericRequest,
        "enabled",
        pb.Payload,
        None,
    ),
    NordVPNSetting.ARP_IGNORE: (
        "SetARPIgnore",
        pb.SetGenericRequest,
        "enabled",
        pb.Payload,
        None,
    ),
    NordVPNSetting.ECH: ("SetECH", pb.SetGenericRequest, "enabled", pb.Payload, None),
    NordVPNSetting.ANALYTICS_CONSENT: (
        "SetAnalytics",
        pb.SetGenericRequest,
        "enabled",
        pb.Payload,
        None,
    ),
}

_SETTING_ERRORS = {
    NordVPNSetting.AUTO_CONNECT: {
        3004: "Unable to save the auto-connect destination",
        3036: "The auto-connect server group is unavailable",
        3041: "An active Dedicated IP subscription is required",
        3042: "The account's Dedicated IP server is unavailable",
        3043: "The account has no assigned Dedicated IP servers",
        3063: "The account has no available Dedicated Servers",
        3066: "An active Dedicated Server subscription is required",
        3067: "The account's Dedicated Server is not ready",
        3068: "Dedicated Server auto-connect requires NordLynx",
        3071: "Dedicated Server auto-connect requires Post-quantum VPN to be off",
        3072: "The account's Dedicated Server setup is incomplete",
        3079: "Named servers can only be used for manual connections",
    },
    NordVPNSetting.ROUTING: {
        3017: "Turn off Meshnet before turning off Routing",
    },
    NordVPNSetting.ARP_IGNORE: {
        3056: "The daemon could not apply the ARP ignore setting",
    },
    NordVPNSetting.ECH: {
        3074: "Encrypted Client Hello requires NordWhisper as the configured protocol",
        3075: "NordVPN has disabled Encrypted Client Hello",
    },
}

_AUTO_CONNECT_RPC_ERRORS = {
    (
        "The specified server is not available at the moment or does not support your connection settings."
    ): "The auto-connect destination is unavailable for the current VPN settings",
    "The specified server does not exist.": "The auto-connect location is unavailable",
    "The specified group does not exist.": "The auto-connect server group is unavailable",
}

_MESHNET_ERRORS = {
    "service_error": {
        pb.MESHNET_NOT_LOGGED_IN: "Sign in to NordVPN before enabling Meshnet",
        pb.MESHNET_API_FAILURE: "NordVPN's Meshnet API returned an error",
        pb.MESHNET_CONFIG_FAILURE: "The daemon could not read or save its Meshnet settings",
    },
    "meshnet_error": {
        pb.MESHNET_NOT_REGISTERED: "The daemon could not register this device with Meshnet",
        pb.MESHNET_LIBRARY_FAILURE: "The daemon could not start the Meshnet tunnel",
        pb.MESHNET_TUNNEL_CLOSED: "The Meshnet tunnel closed before setup completed",
        pb.MESHNET_CONFLICT_WITH_PQ: "Turn off Post-quantum VPN before enabling Meshnet",
        pb.MESHNET_CONFLICT_WITH_PQ_SERVER: "Disconnect the post-quantum VPN tunnel before enabling Meshnet",
    },
}


# Only method-specific, documented results are accepted. Connect returns 1003
# when cancelled; pushed state still determines whether a tunnel is active.
# 3073 means a paused connection was successfully cancelled by Disconnect.
_CONNECT_RESULTS = {1001, 1002, 1003, 2000}

_CONNECT_FINAL = {1002, 1003, 2000}

_DISCONNECT_RESULTS = {1003, 1010, 2003, 3073}


class NordVPNError(Exception):
    """Base exception for the private daemon transport."""


class NordVPNConnectionError(NordVPNError):
    """A daemon RPC could not be completed."""


class NordVPNCommandError(NordVPNError):
    """The daemon rejected or did not complete a command."""

    def __init__(self, code: int | None = None, *, message: str | None = None) -> None:
        self.code = code
        super().__init__(
            message
            if message is not None
            else f"Daemon returned application code {code}"
            if code is not None
            else "Daemon stream ended without a final result"
        )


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
        self._get_feature_toggles = self._channel.unary_unary(
            "/pb.Daemon/GetFeatureToggles",
            request_serializer=pb.Empty.SerializeToString,
            response_deserializer=pb.FeatureToggles.FromString,
        )
        self._meshnet_calls = {
            enabled: self._channel.unary_unary(
                f"/meshpb.Meshnet/{method}",
                request_serializer=pb.Empty.SerializeToString,
                response_deserializer=pb.MeshnetResponse.FromString,
            )
            for enabled, method in ((True, "EnableMeshnet"), (False, "DisableMeshnet"))
        }
        self._set_protocol = self._channel.unary_unary(
            "/pb.Daemon/SetVPNProtocol",
            request_serializer=pb.SetVPNProtocolRequest.SerializeToString,
            response_deserializer=pb.Payload.FromString,
        )
        self._countries = self._channel.unary_unary(
            "/pb.Daemon/Countries",
            request_serializer=pb.Empty.SerializeToString,
            response_deserializer=pb.ServerGroupsList.FromString,
        )
        self._cities = self._channel.unary_unary(
            "/pb.Daemon/Cities",
            request_serializer=pb.CitiesRequest.SerializeToString,
            response_deserializer=pb.ServerGroupsList.FromString,
        )
        self._groups = self._channel.unary_unary(
            "/pb.Daemon/Groups",
            request_serializer=pb.Empty.SerializeToString,
            response_deserializer=pb.ServerGroupsList.FromString,
        )
        self._servers = self._channel.unary_unary(
            "/pb.Daemon/GetServers",
            request_serializer=pb.Empty.SerializeToString,
            response_deserializer=pb.ServersResponse.FromString,
        )
        self._recommended = self._channel.unary_unary(
            "/pb.Daemon/RecommendedServer",
            request_serializer=pb.Empty.SerializeToString,
            response_deserializer=pb.RecommendedServerLocation.FromString,
        )
        self._recent = self._channel.unary_unary(
            "/pb.Daemon/GetRecentConnections",
            request_serializer=pb.RecentConnectionsRequest.SerializeToString,
            response_deserializer=pb.RecentConnectionsResponse.FromString,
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
        self._connect_cancel = self._channel.unary_unary(
            "/pb.Daemon/ConnectCancel",
            request_serializer=pb.Empty.SerializeToString,
            response_deserializer=pb.Payload.FromString,
        )
        self._pause = self._channel.unary_unary(
            "/pb.Daemon/PauseConnection",
            request_serializer=pb.PauseRequest.SerializeToString,
            response_deserializer=pb.Payload.FromString,
        )
        self._setting_calls = {
            setting: self._channel.unary_unary(
                f"/pb.Daemon/{method}",
                request_serializer=request_type.SerializeToString,
                response_deserializer=response_type.FromString,
            )
            for setting, (
                method,
                request_type,
                _,
                response_type,
                _,
            ) in _SETTING_COMMANDS.items()
        }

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
        """Read configured preferences; later changes arrive by push."""
        if self._closed:
            raise NordVPNConnectionError("Daemon client is closed")
        try:
            response = await self._settings(pb.Empty(), timeout=_SUBSCRIPTION_TIMEOUT)
        except aio.AioRpcError as err:
            raise NordVPNConnectionError(f"Settings RPC failed ({err.code().name})") from err
        if response.type != 1000 or not response.HasField("data"):
            raise NordVPNConnectionError(f"Daemon rejected settings request (application code {response.type})")
        return NordVPNSettings.from_proto(response.data)

    async def _async_get_locations(
        self,
        method: str,
        call: aio.UnaryUnaryMultiCallable,
        request: pb.Empty | pb.CitiesRequest,
    ) -> tuple[NordVPNLocation, ...]:
        if self._closed:
            raise NordVPNConnectionError("Daemon client is closed")
        try:
            response = await call(request, timeout=_SUBSCRIPTION_TIMEOUT)
        except aio.AioRpcError as err:
            raise NordVPNConnectionError(f"{method} RPC failed ({err.code().name})") from err
        if response.type != 1000:
            raise NordVPNConnectionError(f"{method} rejected (application code {response.type})")
        locations = {}
        for server in response.servers:
            tag = server.name.strip()
            name = " ".join(tag.replace("_", " ").split())
            if name:
                locations[name] = NordVPNLocation(name, tag)
        return tuple(sorted(locations.values(), key=lambda item: item.name.casefold()))

    async def async_get_countries(self) -> tuple[NordVPNLocation, ...]:
        """Read the countries supported by the configured VPN protocol."""
        countries = await self._async_get_locations("Countries", self._countries, pb.Empty())
        if not countries:
            raise NordVPNConnectionError("Daemon returned no countries")
        return countries

    async def async_get_cities(self, country: str) -> tuple[NordVPNLocation, ...]:
        """Read cities for one daemon-provided country tag."""
        return await self._async_get_locations("Cities", self._cities, pb.CitiesRequest(country=country))

    async def async_get_groups(self) -> frozenset[NordVPNServerGroup]:
        """Read the destination groups advertised by the daemon."""
        groups = await self._async_get_locations("Groups", self._groups, pb.Empty())
        tags = (item.name.casefold().replace(" ", "_") for item in groups)
        return frozenset(NordVPNServerGroup(tag) for tag in tags if tag in NordVPNServerGroup)

    async def async_get_servers(self) -> tuple[NordVPNServer, ...]:
        """Read named servers and their locations for the configured protocol."""
        if self._closed:
            raise NordVPNConnectionError("Daemon client is closed")
        try:
            response = await self._servers(pb.Empty(), timeout=_SUBSCRIPTION_TIMEOUT)
        except aio.AioRpcError as err:
            raise NordVPNConnectionError(f"GetServers RPC failed ({err.code().name})") from err
        match response.WhichOneof("response"):
            case "error":
                raise NordVPNConnectionError(f"GetServers rejected (application code {response.error})")
            case None:
                raise NordVPNConnectionError("GetServers returned no catalog")
        servers = []
        for country in response.servers.servers_by_country:
            for city in country.cities:
                for server in city.servers:
                    hostname = server.host_name.strip().lower()
                    if not hostname or hostname.startswith("."):
                        continue
                    servers.append(
                        NordVPNServer(
                            server.id,
                            hostname,
                            country.country_code,
                            country.country_name,
                            city.city_name,
                            frozenset(CATALOG_GROUPS[group] for group in server.server_groups if group in CATALOG_GROUPS),
                        )
                    )
        return tuple(sorted(servers, key=lambda server: server.hostname))

    async def async_get_recommended_location(self) -> NordVPNRecommendedLocation | None:
        """Ask the daemon which location its default target currently favors."""
        if self._closed:
            raise NordVPNConnectionError("Daemon client is closed")
        try:
            response = await self._recommended(pb.Empty(), timeout=_SUBSCRIPTION_TIMEOUT)
        except aio.AioRpcError as err:
            raise NordVPNConnectionError(f"RecommendedServer RPC failed ({err.code().name})") from err
        location = NordVPNRecommendedLocation(
            response.country_name.strip() or None,
            response.country_code.strip() or None,
            response.city_name.strip() or None,
        )
        return location if location.country or location.country_code else None

    async def async_get_recent_destinations(
        self,
    ) -> tuple[NordVPNRecentDestination, ...]:
        """Read the daemon's stored recent destinations in newest-first order."""
        if self._closed:
            raise NordVPNConnectionError("Daemon client is closed")
        try:
            response = await self._recent(pb.RecentConnectionsRequest(), timeout=_SUBSCRIPTION_TIMEOUT)
        except aio.AioRpcError as err:
            raise NordVPNConnectionError(f"GetRecentConnections RPC failed ({err.code().name})") from err
        return tuple(
            destination for entry in response.connections if (destination := NordVPNRecentDestination.from_proto(entry)) is not None
        )

    async def async_set_protocol(self, protocol: str) -> None:
        """Set the configured protocol without reconnecting or guessing state."""
        if self._closed:
            raise NordVPNConnectionError("Daemon client is closed")
        if protocol not in VPN_PROTOCOL_IDS:
            raise NordVPNCommandError(message=f"Unsupported VPN protocol: {protocol}")
        try:
            response = await self._set_protocol(
                pb.SetVPNProtocolRequest(vpn_protocol=VPN_PROTOCOL_IDS[protocol]),
                timeout=_COMMAND_TIMEOUT,
            )
        except aio.AioRpcError as err:
            raise NordVPNConnectionError(f"SetVPNProtocol RPC failed ({err.code().name})") from err
        if response.type not in {1000, 2000}:
            reason = _PROTOCOL_ERRORS.get(response.type, "VPN protocol change rejected")
            raise NordVPNCommandError(
                response.type,
                message=f"{reason} (application code {response.type})",
            )

    async def async_set_setting(self, setting: NordVPNSetting, enabled: bool) -> None:
        """Validate a setting command without assuming or changing local state."""
        if self._closed:
            raise NordVPNConnectionError("Daemon client is closed")
        if setting == NordVPNSetting.MESHNET:
            await self._async_set_meshnet(enabled)
            return
        _, request_type, field, _, _ = _SETTING_COMMANDS[setting]
        await self._async_send_setting(setting, request_type(**{field: enabled}))

    async def async_set_auto_connect(self, *, server_tag: str, server_group: str) -> None:
        """Replace the enabled daemon's auto-connect destination."""
        if self._closed:
            raise NordVPNConnectionError("Daemon client is closed")
        await self._async_send_setting(
            NordVPNSetting.AUTO_CONNECT,
            pb.SetAutoconnectRequest(enabled=True, server_tag=server_tag, server_group=server_group),
        )

    async def _async_send_setting(self, setting: NordVPNSetting, request: Message) -> None:
        method, _, _, _, status_field = _SETTING_COMMANDS[setting]
        try:
            response = await self._setting_calls[setting](request, timeout=_COMMAND_TIMEOUT)
        except aio.AioRpcError as err:
            if setting == NordVPNSetting.AUTO_CONNECT and err.code().name == "UNKNOWN":
                reason = _AUTO_CONNECT_RPC_ERRORS.get(err.details())
                if reason is not None:
                    raise NordVPNCommandError(message=reason) from err
            raise NordVPNConnectionError(f"{method} RPC failed ({err.code().name})") from err
        if status_field is None:
            if response.type not in {1000, 2000}:
                reason = _SETTING_ERRORS.get(setting, {}).get(response.type)
                raise NordVPNCommandError(
                    response.type,
                    message=f"{reason} (application code {response.type})" if reason else None,
                )
            return
        result = response.WhichOneof("response")
        if result == status_field and getattr(response, status_field) in {0, 1}:
            return
        if result == "error_code" and response.error_code == pb.ALREADY_SET:
            return
        code = getattr(response, result) if result is not None else None
        raise NordVPNCommandError(code, message=f"{method} returned {result or 'no result'} ({code})")

    async def _async_set_meshnet(self, enabled: bool) -> None:
        """Use the Meshnet service and honor the feature flag before enabling."""
        method = "GetFeatureToggles" if enabled else "DisableMeshnet"
        try:
            if enabled:
                features = await self._get_feature_toggles(pb.Empty(), timeout=_COMMAND_TIMEOUT)
                if not features.meshnet_enabled:
                    raise NordVPNCommandError(message="NordVPN has disabled Meshnet")
                method = "EnableMeshnet"
            response = await self._meshnet_calls[enabled](pb.Empty(), timeout=_COMMAND_TIMEOUT)
        except aio.AioRpcError as err:
            raise NordVPNConnectionError(f"{method} RPC failed ({err.code().name})") from err
        result = response.WhichOneof("response")
        if result == "empty":
            return
        code = getattr(response, result) if result is not None else None
        if result == "meshnet_error" and code == (pb.MESHNET_ALREADY_ENABLED if enabled else pb.MESHNET_ALREADY_DISABLED):
            return
        reason = _MESHNET_ERRORS.get(result, {}).get(code)
        raise NordVPNCommandError(
            code,
            message=reason or f"{method} returned {result or 'no result'} ({code})",
        )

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
        if kind == "update_event" and event.update_event == pb.SERVERS_LIST_UPDATE:
            return NordVPNServerListEvent()
        if kind == "login_event" and event.login_event.type in {pb.LOGIN, pb.LOGOUT}:
            return NordVPNLoginEvent(event.login_event.type == pb.LOGIN)
        if kind == "account_modification":
            expiry = event.account_modification
            return NordVPNAccountEvent(expiry.subscription_expires_at if expiry.HasField("subscription_expires_at") else None)
        if kind == "version_health":
            return NordVPNVersionEvent()
        if kind == "pause_event" and event.pause_event.type == pb.RECONNECT_FAILED:
            return NordVPNReconnectFailed()
        return None

    async def async_pause(self, seconds: int) -> None:
        """Ask the daemon to pause and own the automatic reconnection timer."""
        if self._closed:
            raise NordVPNConnectionError("Daemon client is closed")
        if type(seconds) is not int or seconds not in PAUSE_TIMEOUT_OPTIONS.values():
            raise NordVPNCommandError(message="Unsupported pause duration")
        try:
            response = await self._pause(pb.PauseRequest(seconds=seconds), timeout=_COMMAND_TIMEOUT)
        except aio.AioRpcError as err:
            raise NordVPNConnectionError(f"PauseConnection RPC failed ({err.code().name})") from err
        if response.type != 1000:
            reason = _PAUSE_ERRORS.get(response.type, "VPN pause rejected")
            raise NordVPNCommandError(
                response.type,
                message=f"{reason} (application code {response.type})",
            )

    async def async_cancel_connect(self) -> None:
        """Interrupt the daemon's pending connection without waiting for Connect."""
        if self._closed:
            raise NordVPNConnectionError("Daemon client is closed")
        try:
            response = await self._connect_cancel(pb.Empty(), timeout=_COMMAND_TIMEOUT)
        except aio.AioRpcError as err:
            raise NordVPNConnectionError(f"ConnectCancel RPC failed ({err.code().name})") from err
        if response.type not in {1000, 2000}:
            raise NordVPNCommandError(response.type)

    async def async_set_connected(
        self,
        connected: bool,
        *,
        server_tag: str | None = None,
        server_group: str | None = None,
    ) -> None:
        """Consume and validate the entire server stream with a deadline."""
        if self._closed:
            raise NordVPNConnectionError("Daemon client is closed")
        call = (
            self._connect(
                pb.ConnectRequest(server_tag=server_tag or "", server_group=server_group or ""),
                timeout=_COMMAND_TIMEOUT,
            )
            if connected
            else self._disconnect(pb.Empty(), timeout=_COMMAND_TIMEOUT)
        )
        allowed = _CONNECT_RESULTS if connected else _DISCONNECT_RESULTS
        final = _CONNECT_FINAL if connected else _DISCONNECT_RESULTS
        last_code: int | None = None
        try:
            async for response in call:
                last_code = response.type
                if connected and (server_tag is not None or server_group) and last_code == 2000:
                    # The daemon has ignored this destination because another
                    # connection is in progress; this is not a successful switch.
                    raise NordVPNCommandError(
                        last_code,
                        message="A VPN connection is already in progress; wait before changing destination",
                    )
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
