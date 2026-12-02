# NordVPN protocol definitions

Copyright Nord Security and contributors.

This material is licensed under GNU GPL version 3. The original
[LICENSE.md](https://github.com/NordSecurity/nordvpn-linux/blob/a96e6978519f684fb4fd659a56d0e95018ce8bbe/LICENSE.md)
is included as the [license](../LICENSE).

Source: [NordVPN Linux client 6.1.0](https://github.com/NordSecurity/nordvpn-linux/tree/a96e6978519f684fb4fd659a56d0e95018ce8bbe).

First adapted on 2026-11-30, `nordvpn.proto` is a reduced, wire-compatible
subset of the following upstream files, listed relative to the upstream
repository root:

- `protobuf/daemon/account.proto`
- `protobuf/daemon/cities.proto`
- `protobuf/daemon/common.proto`
- `protobuf/daemon/config/analytics_consent.proto`
- `protobuf/daemon/config/group.proto`
- `protobuf/daemon/config/vpn_protocol.proto`
- `protobuf/daemon/connect.proto`
- `protobuf/daemon/features.proto`
- `protobuf/daemon/login.proto`
- `protobuf/daemon/pause.proto`
- `protobuf/daemon/ping.proto`
- `protobuf/daemon/recent_connections.proto`
- `protobuf/daemon/server_selection_rule.proto`
- `protobuf/daemon/servers.proto`
- `protobuf/daemon/set.proto`
- `protobuf/daemon/settings.proto`
- `protobuf/daemon/state.proto`
- `protobuf/daemon/status.proto`
- `protobuf/meshnet/service_response.proto`

It retains only the messages and fields used here and changes the local protobuf
package and filename to avoid descriptor conflicts. The generated Python module
is included.
