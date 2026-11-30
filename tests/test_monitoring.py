# GPLv3; attribution terms: see NOTICE.md.

"""Exercise real daemon RPCs, HA sensor metadata and monitoring recovery."""

import asyncio

import grpc
import pytest

from custom_components.nordvpn._daemon_models import NordVPNStatus
from custom_components.nordvpn._proto import nordvpn_pb2 as pb
from custom_components.nordvpn._transport import NordVPNConnectionError
from custom_components.nordvpn.coordinator import NordVPNCoordinator
from custom_components.nordvpn.sensor import SENSORS, NordVPNSensor


@pytest.fixture
def connected(daemon):
    daemon.state = pb.CONNECTED
    daemon.details = {
        "city": "Amsterdam",
        "country": "Netherlands",
        "hostname": "nl1287.nordvpn.com",
        "ip": "192.0.2.10",
        "name": "Netherlands #1287",
        "vpn_protocol": pb.VPN_PROTOCOL_NORDLYNX,
        "postQuantum": True,
        "upload": 2**54 + 1,
        "download": 2**55 + 3,
        "uptime": 123_456_789_000,
    }
    return daemon


async def test_all_sensors_and_native_units(hass, entry, client, connected):
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    sensors = {item.key: NordVPNSensor(coordinator, item) for item in SENSORS}
    assert {key: sensor.native_value for key, sensor in sensors.items()} == {
        "connection_city": "Amsterdam",
        "connection_country": "Netherlands",
        "connection_hostname": "nl1287.nordvpn.com",
        "connection_ip": "192.0.2.10",
        "connection_server": "Netherlands #1287",
        "connection_protocol": "UDP",
        "connection_technology": "NordLynx",
        "connection_post_quantum": "enabled",
        "status": "connected",
        "connection_tx_bytes": 2**54 + 1,
        "connection_rx_bytes": 2**55 + 3,
        "connection_uptime": 123.456789,
    }
    for key in ("connection_tx_bytes", "connection_rx_bytes"):
        sensor = sensors[key]
        assert sensor.native_unit_of_measurement == "B"
        assert sensor.device_class == "data_size"
        assert sensor.state_class == "total_increasing"
        assert type(sensor.native_value) is int
    assert sensors["connection_uptime"].native_unit_of_measurement == "s"
    assert sensors["connection_uptime"].device_class == "duration"
    assert sensors["connection_uptime"].state_class is None
    assert sensors["connection_post_quantum"].options == ["enabled", "disabled"]
    assert len({frozenset(sensor.device_info["identifiers"]) for sensor in sensors.values()}) == 1
    await coordinator.async_shutdown()


@pytest.mark.parametrize(
    ("protocol", "technology", "transport", "configured"),
    [
        (pb.VPN_PROTOCOL_NORDLYNX, "NordLynx", "UDP", "NordLynx"),
        (pb.VPN_PROTOCOL_OPENVPN_UDP, "OpenVPN", "UDP", "OpenVPN (UDP)"),
        (pb.VPN_PROTOCOL_OPENVPN_TCP, "OpenVPN", "TCP", "OpenVPN (TCP)"),
        (pb.VPN_PROTOCOL_NORDWHISPER, "NordWhisper", None, "NordWhisper"),
        (0, None, None, None),
        (99, None, None, None),
    ],
)
async def test_protocol_mapping(client, connected, protocol, technology, transport, configured):
    connected.details["vpn_protocol"] = connected.protocol = protocol
    status = await client.async_get_status()
    assert status.current_technology == technology
    assert status.current_protocol == transport
    assert (await client.async_get_settings()).protocol == configured


@pytest.mark.parametrize("state", [0, 1, 2, 4, 99])
async def test_inactive_connection_clears_all_tunnel_fields(client, connected, state):
    connected.state = state
    status = await client.async_get_status()
    assert status == NordVPNStatus(state=status.state)
    # The configured protocol is useful even without an active tunnel.
    assert (await client.async_get_settings()).protocol == "NordLynx"


async def test_zero_counters_and_unavailable_uptime(client, connected):
    connected.details.update(upload=0, download=0, uptime=-1, postQuantum=False)
    status = await client.async_get_status()
    assert status.tx_bytes == status.rx_bytes == 0
    assert status.uptime is None
    assert status.post_quantum == "disabled"


async def test_settings_push_does_not_change_active_transport(hass, entry, client, connected, wait_until):
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    connected.push_settings(pb.VPN_PROTOCOL_OPENVPN_TCP)
    await wait_until(lambda: coordinator.data.settings.protocol == "OpenVPN (TCP)")
    assert coordinator.data.status.current_protocol == "UDP"
    assert coordinator.data.status.current_technology == "NordLynx"
    assert connected.connection_calls == ["SubscribeToStateChanges", "Settings"]
    await coordinator.async_shutdown()


async def test_poll_refreshes_raw_counters_and_accepts_session_reset(hass, entry, client, connected):
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    connected.details.update(upload=500, download=800, uptime=5_000_000_000)
    await coordinator.monitoring.async_refresh()
    assert coordinator.monitoring.data.tx_bytes == 500
    assert coordinator.monitoring.data.rx_bytes == 800
    assert coordinator.monitoring.data.uptime == 5
    connected.details.update(upload=0, download=0, uptime=0)
    await coordinator.monitoring.async_refresh()
    assert coordinator.monitoring.data.tx_bytes == coordinator.monitoring.data.rx_bytes == 0
    assert coordinator.monitoring.data.uptime == 0
    assert not {"Connect", "Disconnect"}.intersection(connected.connection_calls)
    await coordinator.async_shutdown()


async def test_status_poll_failure_only_affects_monitoring(hass, entry, client, connected):
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    sensors = {item.key: NordVPNSensor(coordinator, item) for item in SENSORS}
    connected.status_error = grpc.StatusCode.UNAVAILABLE
    await coordinator.monitoring.async_refresh()
    assert not coordinator.monitoring.last_update_success
    assert coordinator.last_update_success
    assert all(
        sensor.available == (key not in {"connection_rx_bytes", "connection_tx_bytes", "connection_uptime"})
        for key, sensor in sensors.items()
    )
    connected.status_error = None
    await coordinator.monitoring.async_refresh()
    assert all(sensor.available for sensor in sensors.values())
    assert coordinator.data.status.city == "Amsterdam"
    assert connected.connection_calls.count("SubscribeToStateChanges") == 1
    await coordinator.async_shutdown()


async def test_late_poll_cannot_overwrite_newer_push(hass, entry, client, connected, wait_until):
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    connected.status_delay = 0.05
    polling = asyncio.create_task(coordinator.monitoring.async_refresh())
    await wait_until(lambda: "Status" in connected.connection_calls)
    connected.push_state(pb.DISCONNECTED)
    await wait_until(lambda: coordinator.data.status.state == "disconnected")
    await polling
    assert coordinator.data.status.state == "disconnected"
    assert coordinator.data.status.city is None
    assert coordinator.monitoring.data.tx_bytes is None
    assert coordinator.monitoring.data.rx_bytes is None
    assert coordinator.monitoring.data.uptime is None
    await coordinator.async_shutdown()


async def test_poll_never_updates_or_notifies_reactive_entities(hass, entry, client, connected, wait_until):
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    await wait_until(
        lambda: (
            coordinator.data.account is not None
            and coordinator.data.version is not None
            and coordinator.data.locations is not None
            and coordinator.data.locations.cities is not None
        )
    )
    pushed_data = coordinator.data
    notifications = []
    remove_listener = coordinator.async_add_listener(lambda: notifications.append(True))
    connected.details.update(
        country="Canada",
        city="Toronto",
        name="Canada #42",
        vpn_protocol=pb.VPN_PROTOCOL_OPENVPN_TCP,
        postQuantum=False,
        upload=1234,
        download=5678,
        uptime=99_000_000_000,
    )
    connected.protocol = pb.VPN_PROTOCOL_OPENVPN_TCP
    await coordinator.monitoring.async_refresh()
    assert coordinator.monitoring.data.tx_bytes == 1234
    assert coordinator.monitoring.data.rx_bytes == 5678
    assert coordinator.monitoring.data.uptime == 99
    assert coordinator.data is pushed_data
    assert not notifications
    assert connected.connection_calls == [
        "SubscribeToStateChanges",
        "Settings",
        "Status",
    ]
    # A refresh requested on the push coordinator also cannot poll reactive values.
    await coordinator.async_refresh()
    assert coordinator.data is pushed_data
    assert connected.connection_calls == [
        "SubscribeToStateChanges",
        "Settings",
        "Status",
    ]
    remove_listener()
    await coordinator.async_shutdown()


async def test_poll_for_another_server_cannot_change_reactive_state(hass, entry, client, connected, wait_until):
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    await wait_until(
        lambda: (
            coordinator.data.account is not None
            and coordinator.data.version is not None
            and coordinator.data.locations is not None
            and coordinator.data.locations.cities is not None
        )
    )
    pushed_data = coordinator.data
    connected.details.update(hostname="another.example", ip="192.0.2.11")
    await coordinator.monitoring.async_refresh()
    assert coordinator.data is pushed_data
    assert coordinator.monitoring.data.tx_bytes is None
    connected.state = pb.DISCONNECTED
    await coordinator.monitoring.async_refresh()
    assert coordinator.data is pushed_data
    assert coordinator.data.status.state == "connected"
    assert coordinator.last_update_success
    await coordinator.async_shutdown()


async def test_push_and_settings_remain_reactive_during_slow_monitoring(hass, entry, client, connected, wait_until):
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    connected.status_delay = 1
    connected.push_state(pb.CONNECTED)
    await wait_until(lambda: "Status" in connected.connection_calls)
    connected.push_settings(pb.VPN_PROTOCOL_OPENVPN_TCP)
    connected.push_state(pb.PAUSED)
    await wait_until(lambda: coordinator.data.status.state == "paused", seconds=0.2)
    assert coordinator.data.settings.protocol == "OpenVPN (TCP)"
    assert coordinator.monitoring.data.uptime is None
    await coordinator.async_shutdown()
    assert coordinator._monitoring_task is None


async def test_disconnected_monitoring_does_not_call_status_rpc(hass, entry, client, daemon):
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    await coordinator.monitoring.async_refresh()
    assert coordinator.monitoring.data.uptime is None
    assert daemon.connection_calls == ["SubscribeToStateChanges", "Settings"]
    await coordinator.async_shutdown()


async def test_reconnect_refreshes_settings_changed_during_outage(hass, entry, client, connected, wait_until, monkeypatch):
    from custom_components.nordvpn import coordinator as coordinator_module

    monkeypatch.setattr(coordinator_module, "_RECONNECT_INITIAL_DELAY", 0.02)
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    connected.subscription_error = grpc.StatusCode.UNAVAILABLE
    connected.publish(grpc.StatusCode.UNAVAILABLE)
    await wait_until(lambda: not coordinator.last_update_success)
    connected.protocol = pb.VPN_PROTOCOL_OPENVPN_TCP
    connected.subscription_error = None
    await wait_until(lambda: coordinator.last_update_success)
    assert coordinator.data.settings.protocol == "OpenVPN (TCP)"
    await coordinator.async_shutdown()


@pytest.mark.parametrize("code", [0, 3000, 9999])
async def test_settings_rejection_is_not_a_default_value(client, daemon, code):
    daemon.settings_code = code
    with pytest.raises(NordVPNConnectionError, match=f"application code {code}"):
        await client.async_get_settings()


async def test_read_rpc_deadline_and_closed_client(client, daemon, monkeypatch):
    from custom_components.nordvpn import _transport

    monkeypatch.setattr(_transport, "_SUBSCRIPTION_TIMEOUT", 0.01)
    daemon.status_delay = 1
    with pytest.raises(NordVPNConnectionError, match="DEADLINE_EXCEEDED"):
        await client.async_get_status()
    await client.async_close()
    for method in (client.async_get_status, client.async_get_settings):
        with pytest.raises(NordVPNConnectionError, match="closed"):
            await method()
