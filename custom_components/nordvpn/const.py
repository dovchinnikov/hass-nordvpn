# GPLv3; attribution terms: see NOTICE.md.

"""Constants for the NordVPN integration."""

DOMAIN = "nordvpn"

SIGNAL_RECONNECT_FAILED = "nordvpn_reconnect_failed_{}"

AUTOMATIC_LOCATION = "Automatic"

AUTOMATIC_SERVER_GROUP = "automatic"

CONF_COUNTRY = "country"

CONF_CITY = "city"

CONF_SERVER = "server"

CONF_SERVER_GROUP = "server_group"

CONF_SOCKET_PATH = "socket_path"

CONF_POLL_INTERVAL = "poll_interval"

CONF_PAUSE_TIMEOUT = "pause_timeout"

DEFAULT_SOCKET_PATH = "/run/nordvpn/nordvpnd.sock"

DEFAULT_POLL_INTERVAL = 1

DEFAULT_PAUSE_TIMEOUT = "15m"

PAUSE_TIMEOUT_OPTIONS = {
    "5m": 300,
    "15m": 900,
    "30m": 1800,
    "1h": 3600,
    "24h": 86400,
}
