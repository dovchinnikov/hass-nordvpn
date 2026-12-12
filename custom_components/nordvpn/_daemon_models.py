# GPLv3; attribution terms: see NOTICE.md.

"""Data and protobuf conversions shared by the NordVPN daemon integration."""

import re
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from enum import StrEnum
from time import monotonic
from typing import Self

from ._proto import nordvpn_pb2 as pb


class ConnectionState(StrEnum):
    """Reported VPN states, independent of transport availability."""

    DISCONNECTED = "disconnected"
    CONNECTING = "connecting"
    CONNECTED = "connected"
    PAUSED = "paused"
    UNKNOWN = "unknown"


class NordVPNServerGroup(StrEnum):
    """Current group tags accepted by NordVPN's daemon."""

    DOUBLE_VPN = "double_vpn"
    ONION_OVER_VPN = "onion_over_vpn"
    DEDICATED_IP = "dedicated_ip"
    DEDICATED_SERVER = "dedicated_server"
    OBFUSCATED = "obfuscated"
    STANDARD = "standard_vpn_servers"


_STATES = {
    pb.DISCONNECTED: ConnectionState.DISCONNECTED,
    pb.CONNECTING: ConnectionState.CONNECTING,
    pb.CONNECTED: ConnectionState.CONNECTED,
    pb.PAUSED: ConnectionState.PAUSED,
}

_CONNECTION_ORIGINS = {
    pb.MANUAL: "manual",
    pb.AUTO: "automatic",
}

_SERVER_GROUPS = {
    pb.DOUBLE_VPN: "double_vpn",
    pb.ONION_OVER_VPN: "onion_over_vpn",
    pb.DEDICATED_IP: "dedicated_ip",
    pb.STANDARD_VPN_SERVERS: "standard_vpn_servers",
    pb.OVPN_OBFUSCATED: "openvpn_obfuscated",
    pb.DEDICATED_SERVER: "dedicated_server",
    pb.NW_OBFUSCATED: "nordwhisper_obfuscated",
}

CATALOG_GROUPS = {
    pb.DOUBLE_VPN: NordVPNServerGroup.DOUBLE_VPN,
    pb.ONION_OVER_VPN: NordVPNServerGroup.ONION_OVER_VPN,
    pb.DEDICATED_IP: NordVPNServerGroup.DEDICATED_IP,
    pb.DEDICATED_SERVER: NordVPNServerGroup.DEDICATED_SERVER,
    pb.NW_OBFUSCATED: NordVPNServerGroup.OBFUSCATED,
    pb.STANDARD_VPN_SERVERS: NordVPNServerGroup.STANDARD,
}

# The daemon unified technology and transport in VPNProtocol in version 6.1.
# Only OpenVPN exposes a selectable UDP/TCP transport; NordLynx uses UDP.
_PROTOCOLS = {
    pb.VPN_PROTOCOL_NORDLYNX: ("NordLynx", "NordLynx", "UDP"),
    pb.VPN_PROTOCOL_OPENVPN_UDP: ("OpenVPN (UDP)", "OpenVPN", "UDP"),
    pb.VPN_PROTOCOL_OPENVPN_TCP: ("OpenVPN (TCP)", "OpenVPN", "TCP"),
    pb.VPN_PROTOCOL_NORDWHISPER: ("NordWhisper", "NordWhisper", None),
}

VPN_PROTOCOL_IDS = {details[0]: value for value, details in _PROTOCOLS.items()}

VPN_PROTOCOL_OPTIONS = tuple(VPN_PROTOCOL_IDS)

_ANALYTICS_CONSENT = {
    pb.CONSENT_GRANTED: True,
    pb.CONSENT_DENIED: False,
}


@dataclass(frozen=True)
class NordVPNStatus:
    """An immutable daemon reading, including active tunnel or pause details."""

    state: ConnectionState
    city: str | None = None
    country: str | None = None
    hostname: str | None = None
    ip: str | None = None
    server: str | None = None
    current_protocol: str | None = None
    current_technology: str | None = None
    post_quantum: str | None = None
    tx_bytes: int | None = None
    rx_bytes: int | None = None
    uptime: float | None = None
    country_code: str | None = None
    requested_country: str | None = None
    requested_country_code: str | None = None
    requested_city: str | None = None
    requested_server: str | None = None
    requested_server_group: str | None = None
    connection_origin: str | None = None
    obfuscated: bool | None = None
    is_mesh_peer: bool | None = None
    ech: bool | None = None
    paused_at: datetime | None = None
    pause_deadline: float | None = None

    @classmethod
    def from_proto(cls, status: pb.StatusResponse) -> Self:
        state = _STATES.get(status.state, ConnectionState.UNKNOWN)
        if state == ConnectionState.PAUSED and status.HasField("paused_at"):
            try:
                paused_at = status.paused_at.ToDatetime(tzinfo=UTC)
            except ValueError:
                return cls(state=state)
            return cls(
                state=state,
                paused_at=paused_at,
                pause_deadline=monotonic() + status.pause_remaining_duration_sec,
            )
        if state != ConnectionState.CONNECTED:
            # Never retain the previous server or present inactive tunnel counters.
            return cls(state=state)
        _, technology, protocol = _PROTOCOLS.get(status.vpn_protocol, (None, None, None))
        requested = status.parameters
        return cls(
            state=state,
            city=status.city or None,
            country=status.country or None,
            hostname=status.hostname or None,
            ip=status.ip or None,
            server=status.name or None,
            current_protocol=protocol,
            current_technology=technology,
            post_quantum="enabled" if status.postQuantum else "disabled",
            tx_bytes=status.upload,
            rx_bytes=status.download,
            uptime=status.uptime / 1_000_000_000 if status.uptime >= 0 else None,
            country_code=status.country_code or None,
            requested_country=requested.country or None,
            requested_country_code=requested.country_code or None,
            requested_city=requested.city or None,
            requested_server=requested.server_name or None,
            requested_server_group=_SERVER_GROUPS.get(requested.group),
            connection_origin=_CONNECTION_ORIGINS.get(requested.source),
            obfuscated=status.obfuscated,
            is_mesh_peer=status.is_mesh_peer,
            ech=status.ech if status.vpn_protocol == pb.VPN_PROTOCOL_NORDWHISPER else None,
        )


@dataclass(frozen=True)
class NordVPNSettings:
    """Configured preferences, distinct from the active tunnel's status."""

    protocol: str | None
    post_quantum: bool | None = None
    real_time_protection: bool | None = None
    auto_connect: bool | None = None
    lan_discovery: bool | None = None
    firewall: bool | None = None
    kill_switch: bool | None = None
    routing: bool | None = None
    arp_ignore: bool | None = None
    ech: bool | None = None
    analytics_consent: bool | None = None
    meshnet: bool | None = None
    auto_connect_country: str | None = None
    auto_connect_city: str | None = None
    auto_connect_country_code: str | None = None
    auto_connect_group: int = pb.UNDEFINED_GROUP

    @property
    def auto_connect_group_tag(self) -> NordVPNServerGroup | None:
        return CATALOG_GROUPS.get(self.auto_connect_group)

    @classmethod
    def from_proto(cls, settings: pb.Settings) -> Self:
        auto_connect = settings.auto_connect_data
        return cls(
            protocol=_PROTOCOLS.get(settings.vpn_protocol, (None, None, None))[0],
            post_quantum=settings.postquantum_vpn,
            real_time_protection=settings.real_time_protection,
            auto_connect=auto_connect.enabled if settings.HasField("auto_connect_data") else None,
            lan_discovery=settings.lan_discovery,
            firewall=settings.firewall,
            kill_switch=settings.kill_switch,
            routing=settings.routing,
            arp_ignore=settings.arp_ignore,
            ech=settings.ech if settings.vpn_protocol == pb.VPN_PROTOCOL_NORDWHISPER else None,
            analytics_consent=_ANALYTICS_CONSENT.get(settings.analytics_consent),
            meshnet=settings.meshnet,
            auto_connect_country=auto_connect.country or None,
            auto_connect_city=auto_connect.city or None,
            auto_connect_country_code=auto_connect.country_code or None,
            auto_connect_group=auto_connect.server_group,
        )


@dataclass(frozen=True)
class NordVPNLocation:
    """A display name and its daemon-provided destination tag."""

    name: str
    tag: str

    def matches(self, value: str | None) -> bool:
        return value is not None and _location_name(self.tag) == _location_name(value)


def daemon_location_tag(value: str) -> str:
    """Normalize a location as NordVPN does when selecting a server."""
    return "_".join(re.sub(r"[^0-9a-zA-Z _-]+", "", value).lower().split()).rstrip("_")


def _location_name(value: str) -> str:
    """Compare raw location names, display names and daemon tags."""
    return " ".join(daemon_location_tag(value).replace("_", " ").split())


@dataclass(frozen=True)
class NordVPNServer:
    """A named server available under the daemon's configured protocol."""

    server_id: int
    hostname: str
    country_code: str
    country: str
    city: str
    groups: frozenset[NordVPNServerGroup]

    @property
    def tag(self) -> str:
        # Connect expects the first hostname label (e.g. nl123).
        return self.hostname.partition(".")[0]

    def matches_location(self, country: str | None, city: str | None) -> bool:
        return (country is None or _location_name(country) in {self.country_code.casefold(), _location_name(self.country)}) and (
            city is None or _location_name(city) == _location_name(self.city)
        )


@dataclass(frozen=True)
class NordVPNRecommendedLocation:
    """The location returned by the daemon's global recommendation."""

    country: str | None
    country_code: str | None
    city: str | None


@dataclass(frozen=True)
class NordVPNRecentDestination:
    """A reconnectable destination reported by the daemon's recent list."""

    type: str
    country: str | None
    country_code: str | None
    city: str | None
    group: NordVPNServerGroup | None
    server: str | None
    server_name: str | None

    @classmethod
    def from_proto(cls, entry: pb.RecentConnectionModel) -> Self | None:
        country = entry.country.strip() or None
        country_code = entry.country_code.strip() or None
        city = entry.city.strip() or None
        group = CATALOG_GROUPS.get(entry.group)
        server = entry.specific_server.strip().lower()
        if not re.fullmatch(r"[a-z]{2}-?[a-z]*[0-9]+", server):
            server = None
        has_country = country is not None or country_code is not None
        match entry.connection_type:
            case pb.COUNTRY if has_country and entry.group == pb.UNDEFINED_GROUP:
                type_ = "country"
            case pb.CITY if has_country and city and entry.group == pb.UNDEFINED_GROUP:
                type_ = "city"
            case pb.SPECIFIC_SERVER if server and entry.group == pb.UNDEFINED_GROUP:
                type_ = "server"
            case pb.GROUP if group and group != NordVPNServerGroup.STANDARD:
                type_ = "group"
            case pb.COUNTRY_WITH_GROUP if has_country and group and group != NordVPNServerGroup.STANDARD:
                type_ = "country_with_group"
            case pb.SPECIFIC_SERVER_WITH_GROUP if group and group != NordVPNServerGroup.STANDARD:
                if server:
                    type_ = "server_with_group"
                elif not entry.specific_server and has_country and city:
                    # The daemon uses this rule for a city selected with a specialty group.
                    type_ = "city_with_group"
                else:
                    return None
            case _:
                return None
        return cls(
            type_,
            country,
            country_code,
            city,
            group,
            server,
            (entry.specific_server_name.strip() or None) if server else None,
        )


class NordVPNSetting(StrEnum):
    """The boolean preferences exposed as configuration switches."""

    POST_QUANTUM = "post_quantum"
    REAL_TIME_PROTECTION = "real_time_protection"
    AUTO_CONNECT = "auto_connect"
    LAN_DISCOVERY = "lan_discovery"
    FIREWALL = "firewall"
    KILL_SWITCH = "kill_switch"
    ROUTING = "routing"
    ARP_IGNORE = "arp_ignore"
    ECH = "ech"
    ANALYTICS_CONSENT = "analytics_consent"
    MESHNET = "meshnet"


_SERVICE_STATUSES = {
    1000: "active",
    3020: "inactive",
}

_MFA_STATUSES = {
    pb.ENABLED: "enabled",
    pb.DISABLED: "disabled",
}


@dataclass(frozen=True)
class NordVPNAccount:
    """Non-secret account metadata and assigned server IDs for destination choice."""

    email: str | None
    username: str | None
    subscription_status: str
    subscription_expires_at: str | None
    mfa_status: str | None
    created_on: str | None
    dedicated_ip_status: str | None
    dedicated_ip_expires_at: str | None
    dedicated_server_status: str | None
    dedicated_server_expires_at: str | None
    dedicated_ip_server_ids: frozenset[int] = frozenset()

    @classmethod
    def from_proto(cls, account: pb.AccountResponse) -> Self:
        return cls(
            email=account.email or None,
            username=account.username or None,
            subscription_status=_SERVICE_STATUSES[account.type],
            subscription_expires_at=account.subscription_expires_at or None,
            mfa_status=_MFA_STATUSES.get(account.mfa_status),
            created_on=account.created_on or None,
            dedicated_ip_status=_SERVICE_STATUSES.get(account.dedicated_ip_status),
            dedicated_ip_expires_at=account.last_dedicated_ip_expires_at or None,
            dedicated_server_status=_SERVICE_STATUSES.get(account.dedicated_server_status),
            dedicated_server_expires_at=account.dedicated_servers_service_expires_at or None,
            dedicated_ip_server_ids=frozenset(
                server_id for allocation in account.dedicated_ip_services for server_id in allocation.server_ids if server_id > 0
            ),
        )

    def attributes(self) -> dict[str, str | None]:
        attributes = asdict(self)
        attributes.pop("dedicated_ip_server_ids")
        return attributes


@dataclass(frozen=True)
class NordVPNVersion:
    version: str
    update_available: bool


@dataclass(frozen=True)
class NordVPNLoginEvent:
    logged_in: bool


@dataclass(frozen=True)
class NordVPNAccountEvent:
    subscription_expires_at: str | None


@dataclass(frozen=True)
class NordVPNVersionEvent:
    """A version-health event requests a fresh daemon version reading."""


@dataclass(frozen=True)
class NordVPNServerListEvent:
    """The daemon refreshed its server catalog."""


@dataclass(frozen=True)
class NordVPNReconnectFailed:
    """The daemon failed to reconnect automatically after a pause."""


type NordVPNUpdate = (
    NordVPNStatus
    | NordVPNSettings
    | NordVPNLoginEvent
    | NordVPNAccountEvent
    | NordVPNVersionEvent
    | NordVPNServerListEvent
    | NordVPNReconnectFailed
)
