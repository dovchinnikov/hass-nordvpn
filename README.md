# NordVPN for Home Assistant

Control and monitor NordVPN on the Linux host running Home Assistant.

This integration is not affiliated with or endorsed by Nord Security.

## Installation

Requires Home Assistant 2026.11.0 or newer and access to a NordVPN Linux daemon
on the same host.

### Home Assistant Marketplace

1. Open [NordVPN in your Home Assistant Marketplace](https://my.home-assistant.io/redirect/marketplace_repository/?owner=dovchinnikov&repository=hass-nordvpn&category=integration).
   You can also go to **Settings → Marketplace → Add from link** and enter
   `https://github.com/dovchinnikov/hass-nordvpn`.
2. Connect GitHub if prompted. Marketplace installs from public GitHub
   repositories.
3. Open **NordVPN** in the Marketplace and select **Install**. Restart Home
   Assistant if prompted.

For a manual installation, copy the repository's `custom_components/nordvpn`
directory into the `custom_components` directory in your Home Assistant
configuration directory, then restart Home Assistant.

### Configure NordVPN

- Install the NordVPN Linux daemon on the same host as Home Assistant. Sign in
  through NordVPN before connecting. See
  [NordVPN's Linux sign-in instructions](https://support.nordvpn.com/hc/en-us/articles/20196094470929-How-to-install-the-NordVPN-app-on-Linux-distributions).
- Give Home Assistant access to the daemon's Unix socket. The process needs
  socket permissions and must map to host UID 0 or a host user in the `nordvpn`
  group. See
  [NordVPN's Linux socket permissions guide](https://support.nordvpn.com/hc/en-us/articles/20466091071505-Linux-error-Permission-denied-accessing-run-nordvpn-nordvpnd-sock).
- For Home Assistant Container, bind-mount the socket's directory, for example
  `/run/nordvpn:/run/nordvpn:ro`. Mounting the directory lets Home Assistant keep
  accessing the socket if the daemon recreates it.

Open **Settings → Devices & services → Add integration → NordVPN** and enter
the socket path as seen by Home Assistant. The default is
`/run/nordvpn/nordvpnd.sock`. Use **NordVPN → Configure** to change the socket
path and polling interval after setup.

## Features

The entity IDs below are the defaults for a fresh setup.

### Connection controls

- Connection (`switch.nordvpn_connection`) connects, disconnects, or cancels
  a connection attempt.
- Pause (`button.nordvpn_pause`) pauses the VPN or resumes it early.
- Pause timeout (`select.nordvpn_pause_timeout`) offers 5 minutes, 15 minutes,
  30 minutes, 1 hour, and 24 hours.  
  NordVPN resumes automatically when the pause timer expires.
- Pause events (`event.nordvpn_pause`) report `reconnect_failed` when NordVPN
  fails to reconnect automatically after the pause timer expires. In an
  automation, use **Event received** and select **Automatic reconnection failed**.

### Destination selectors

- Country (`select.nordvpn_country`)
- City (`select.nordvpn_city`)
- Server (`select.nordvpn_server`)
- Specialty server (`select.nordvpn_specialty_server`) supports Double VPN,
  Onion over VPN, Dedicated IP, Dedicated Server, and Obfuscated.

Home Assistant stores the destination locally and sends it only as a `Connect`
argument. While connected, changing it calls `Connect` immediately and the
daemon switches tunnels.

When NordVPN has a compatible Dedicated IP assignment for your account, choose
Dedicated IP under Specialty server to see your assignments in Server. With
Automatic, NordVPN picks one for you.

For Dedicated Server, NordVPN selects your server automatically. This requires
an active Dedicated Server service and NordLynx with Post-quantum VPN disabled.

### Connection sensors

- Status (`sensor.nordvpn_connection`) shows the VPN state.

While connected, Status also shows the readings below as attributes when NordVPN
provides them. Their individual sensors are disabled by default.

While paused, Status exposes the pause start time as `paused_at` when the
daemon provides it. The value is an ISO 8601 timestamp in UTC.

- Connection country (`sensor.nordvpn_connection_country`)
- Connection city (`sensor.nordvpn_connection_city`)
- Connection server (`sensor.nordvpn_connection_server`)
- Connection hostname (`sensor.nordvpn_connection_hostname`)
- Connection IP (`sensor.nordvpn_connection_ip`)
- Connection technology (`sensor.nordvpn_connection_technology`) shows NordLynx,
  OpenVPN, or NordWhisper.
- Connection protocol (`sensor.nordvpn_connection_protocol`) shows UDP or TCP
  transport when available.
- Connection post-quantum VPN (`sensor.nordvpn_connection_post_quantum_vpn`)

Byte totals and uptime are available through these sensors, also disabled by
default.

- Connection RX bytes (`sensor.nordvpn_connection_rx_bytes`)
- Connection TX bytes (`sensor.nordvpn_connection_tx_bytes`)
- Connection uptime (`sensor.nordvpn_connection_uptime`)

The polling interval for byte totals and uptime defaults to 1 second while
connected and is configurable in the integration options.

### Diagnostics

- Account (`sensor.nordvpn_account`) shows login status. Home Assistant admins
  can view account and subscription details below the socket and polling settings
  in the **NordVPN → Configure** dialog.
- Daemon update available (`binary_sensor.nordvpn_daemon_update_available`)
  indicates whether a daemon update is available.

### Settings

#### Entities enabled by default

- Protocol (`select.nordvpn_protocol`) offers NordLynx, OpenVPN over UDP or TCP,
  and NordWhisper.
- Post-quantum VPN (`switch.nordvpn_post_quantum_vpn`)
- Encrypted Client Hello (ECH) for NordWhisper (`switch.nordvpn_ech`)
- Analytics consent (`switch.nordvpn_analytics_consent`)

The NordVPN daemon applies protocol, post-quantum VPN, and ECH changes on the next
VPN connection, whether set in Home Assistant or the CLI.

#### Entities disabled by default

The disabled controls can affect networking for the whole host. Enable
the controls you need in entity settings.

- Firewall (`switch.nordvpn_firewall`)
- Kill switch (`switch.nordvpn_kill_switch`)
- Routing (`switch.nordvpn_routing`)
- LAN discovery (`switch.nordvpn_lan_discovery`)
- Real-time protection (`switch.nordvpn_real_time_protection`)
- Auto-connect (`switch.nordvpn_auto_connect`)
- Auto-connect country (`select.nordvpn_auto_connect_country`)
- Auto-connect city (`select.nordvpn_auto_connect_city`)
- Auto-connect group (`select.nordvpn_auto_connect_group`)
- Meshnet (`switch.nordvpn_meshnet`)
- ARP ignore (`switch.nordvpn_arp_ignore`)

### Actions

- Get recommended location (`nordvpn.get_recommended_location`) returns
  NordVPN's recommended location.
- Get recent destinations (`nordvpn.get_recent_destinations`) returns the
  daemon's recent connection destinations.
- Get servers (`nordvpn.get_servers`) returns the server catalog.
- Connect (`nordvpn.connect`) connects to a country, city, exact server, or
  server group for the current session. It also switches tunnels while
  connected. Your saved destination selectors and auto-connect settings stay
  the same.

The optional country, city, and server dropdowns are populated from the daemon
catalogs. They share the choices from loaded entries and accept typed values.

- `country` takes a country name or code.
- `city` takes a city name. Add `country` to distinguish cities with the same name.
- `server` takes an exact server tag. `country` and `city` are ignored when a
  server is chosen.
- `group` offers NordVPN's predefined groups in a dropdown. It also accepts the
  group name you would pass to `--group` or `-g`. Use it on its own or with a
  destination supported by that group. Use `nordvpn groups` to see the groups
  available with your current settings.

In YAML, `destination` is an alternative to the `country`, `city`, and `server`
fields. It accepts the same destination string as `nordvpn connect`.
[NordVPN Linux CLI source](https://github.com/NordSecurity/nordvpn-linux/blob/6.2.0/cli/cli_connect.go)

For Quick Connect, omit the destination fields and `group`.

```yaml
action: nordvpn.connect
data:
  config_entry_id: YOUR_CONFIG_ENTRY_ID
  country: NL
  city: Amsterdam
```

## Limitations

### NordVPN limitations

- Browser sign-in and reauthentication use a `nordvpn://` callback handled by
  NordVPN. The daemon API does not offer a redirect back to Home Assistant.
  For a headless host, see [NordVPN's CLI sign-in guide](https://support.nordvpn.com/hc/en-us/articles/20286980309265-How-to-log-in-to-NordVPN-without-a-GUI-using-a-token).

### Home Assistant limitations

- Home Assistant's standard button row labels both pause and resume as
  Press. The icon shows which action comes next.
- Switch and selector descriptions are stored in the `description` entity
  attribute. The default controls do not display them. Administrators can
  find them in More info → ⋮ → Details → Attributes. Dashboard cards can
  display the attribute alongside the controls.

### Future development

- Meshnet peer devices and status, local Meshnet details, peer refresh and
  removal, nickname editing, network permissions, peer selection for routing,
  and enrollment through invitations.

### Out of scope

- Manage Meshnet file sharing on the Linux host, including file-sharing
  permissions, automatic acceptance, transfer actions, progress, and history.
- Collect diagnostic archives with `nordvpn diagnostics` on the Linux host.
  The ZIP is saved on the host and must be retrieved from there.
- Rate your last connection with `nordvpn rate` on the Linux host.
- Reset NordVPN settings from the Linux host. A reset disconnects the VPN
  and restores firewall defaults. If you request sign-out during the reset,
  sign back in through NordVPN on the host.
- Configure custom DNS, port and subnet allowlists, and firewall marks on the
  Linux host. These settings can affect connectivity for the whole host.
- System tray visibility and desktop notifications stay with the NordVPN
  app on the Linux desktop.
- Sign-out and token revocation stay with NordVPN on Linux or Nord Account.

## Development

Tested with Home Assistant Container 2026.12.2 and NordVPN Linux 6.2.1.

Use Python 3.14.2 or newer; development is tested with Python 3.14.10. Install
the development dependencies from the repository root:

```sh
pip install -r requirements.txt
python -m pytest --cov --cov-report=term-missing
```
