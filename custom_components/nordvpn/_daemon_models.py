# GPLv3; attribution terms: see NOTICE.md.

"""Data and protobuf conversions shared by the NordVPN daemon integration."""

from dataclasses import asdict, dataclass
from enum import StrEnum
from typing import Self

from ._proto import nordvpn_pb2 as pb


class ConnectionState(StrEnum):
    """Reported VPN states, independent of transport availability."""

    DISCONNECTED = "disconnected"
    CONNECTING = "connecting"
    CONNECTED = "connected"
    PAUSED = "paused"
    UNKNOWN = "unknown"


_STATES = {
    pb.DISCONNECTED: ConnectionState.DISCONNECTED,
    pb.CONNECTING: ConnectionState.CONNECTING,
    pb.CONNECTED: ConnectionState.CONNECTED,
    pb.PAUSED: ConnectionState.PAUSED,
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


@dataclass(frozen=True)
class NordVPNStatus:
    """An immutable daemon reading, with raw bytes and uptime in seconds."""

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

    @classmethod
    def from_proto(cls, status: pb.StatusResponse) -> Self:
        state = _STATES.get(status.state, ConnectionState.UNKNOWN)
        if state != ConnectionState.CONNECTED:
            # Never retain the previous server or present inactive tunnel counters.
            return cls(state=state)
        _, technology, protocol = _PROTOCOLS.get(status.vpn_protocol, (None, None, None))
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

    @classmethod
    def from_proto(cls, settings: pb.Settings) -> Self:
        return cls(
            protocol=_PROTOCOLS.get(settings.vpn_protocol, (None, None, None))[0],
            post_quantum=settings.postquantum_vpn,
            real_time_protection=settings.real_time_protection,
            auto_connect=settings.auto_connect_data.enabled if settings.HasField("auto_connect_data") else None,
            lan_discovery=settings.lan_discovery,
            firewall=settings.firewall,
            kill_switch=settings.kill_switch,
        )


@dataclass(frozen=True)
class NordVPNLocation:
    """A display name and its daemon-provided destination tag."""

    name: str
    tag: str

    def matches(self, value: str | None) -> bool:
        return value is not None and self.name.casefold() == " ".join(value.replace("_", " ").split()).casefold()


class NordVPNSetting(StrEnum):
    """The boolean preferences exposed as configuration switches."""

    POST_QUANTUM = "post_quantum"
    REAL_TIME_PROTECTION = "real_time_protection"
    AUTO_CONNECT = "auto_connect"
    LAN_DISCOVERY = "lan_discovery"
    FIREWALL = "firewall"
    KILL_SWITCH = "kill_switch"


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
    """Non-secret account metadata, kept only on the login entity."""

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
        )

    def attributes(self) -> dict[str, str | None]:
        return asdict(self)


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


type NordVPNUpdate = NordVPNStatus | NordVPNSettings | NordVPNLoginEvent | NordVPNAccountEvent | NordVPNVersionEvent
