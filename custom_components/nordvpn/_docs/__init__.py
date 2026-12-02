# GPLv3; attribution terms: see NOTICE.md and ../NOTICE.md.

"""More Info descriptions keyed by stable NordVPN entity keys."""

# Keep the upstream-adapted help text together in this map so its attribution
# stays with the adjacent NOTICE.md.
CONTROL_DESCRIPTIONS: dict[str, str] = {
    "pause_timeout": "Choose how long the next press of Pause will pause the VPN.",
    "protocol": ("Sets the VPN protocol. Reconnect to apply it to an active VPN connection."),
    "city": ("Choose a city in the selected country. Automatic lets NordVPN choose a server in that country."),
    "country": ("Choose a country for the manual VPN connection. Automatic lets NordVPN choose a country."),
    "specialty_server": ("Choose a server group such as Double VPN or Onion over VPN. Automatic clears the specialty group preference."),
    "server": ("Choose an individual server in the selected location and group. Automatic lets NordVPN pick the server."),
    "auto_connect_country": ("Choose a country for Auto-connect at startup. Changing the country resets Auto-connect city to Automatic."),
    "auto_connect_city": (
        "Choose a city in the selected Auto-connect country. Automatic lets NordVPN choose a server in that country at startup."
    ),
    "auto_connect_group": ("Choose a server group for Auto-connect at startup. Automatic clears the group preference."),
    "connection": (
        "Turn on to connect to NordVPN using the selected destination. Turn off to disconnect, cancel a connection attempt, or end a pause."
    ),
    "post_quantum": (
        "Enables or disables post-quantum encryption. When enabled, the encryption "
        "protects your VPN connection against potential quantum computer attacks. "
        "Currently, post-quantum encryption works only with standard NordLynx "
        "servers, so it won’t activate when you use a dedicated IP, OpenVPN or "
        "NordWhisper. The feature is not compatible with Meshnet."
    ),
    "real_time_protection": (
        "Real-time protection blocks scam and phishing attempts and reduces "
        "intrusive ads while you’re connected to the VPN. Real-time protection "
        "works with our default DNS servers only. If custom DNS is active, we’ll "
        "turn it off once you turn on real-time protection."
    ),
    "auto_connect": (
        "Enables or disables auto-connect. When enabled, this feature will automatically try to connect to VPN on operating system startup."
    ),
    "lan_discovery": (
        "Access printers, TVs, and other devices on your local network while "
        "connected to a VPN. Turning on local network discovery will remove your "
        "private subnets from the allowlist."
    ),
    "firewall": "Enables or disables use of the firewall.",
    "kill_switch": (
        "Enables or disables Kill Switch. This security feature blocks your device "
        "from accessing the Internet while not connected to the VPN or in case "
        "connection with a VPN server is lost."
    ),
    "routing": (
        "Allows routing traffic through VPN servers and peer devices in Meshnet. "
        "This setting must be enabled to send your traffic through a VPN server or "
        "a peer device. If the setting is disabled, the app will only initiate "
        "necessary connections to a VPN server or a peer device but won’t start "
        "traffic routing."
    ),
    "arp_ignore": (
        "Controls whether your device ignores or responds to ARP requests while the "
        "VPN is active. By default, arp-ignore is on. This means ARP requests are "
        "ignored to prevent VPN exposure."
    ),
    "ech": (
        "Turns Encrypted Client Hello (ECH) on or off. ECH encrypts the server name "
        "during the TLS handshake, making your connection more private. Only "
        "available for the NordWhisper protocol."
    ),
    "analytics_consent": (
        "Help us improve by sending anonymous aggregate data: crash reports, OS "
        "version, marketing performance, and feature usage data – nothing that "
        "could identify you."
    ),
    "meshnet": (
        "Enables or disables Meshnet on this device. Meshnet is a way to safely "
        "access other devices, no matter where in the world they are. Once set up, "
        "Meshnet functions just like a secure local area network (LAN) — it "
        "connects devices directly. It also allows securely sending files to other "
        "devices. Routing your traffic through a Meshnet peer requires NordLynx as "
        "the configured VPN protocol."
    ),
}
