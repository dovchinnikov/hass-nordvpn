# GPLv3; attribution terms: see NOTICE.md.

"""Data and protobuf conversions shared by the NordVPN daemon integration."""

from enum import StrEnum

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
