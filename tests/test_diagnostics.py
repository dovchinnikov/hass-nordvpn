# GPLv3; attribution terms: see NOTICE.md.

"""Account/version snapshots, reactive events and unavailable sensor states."""

import grpc
import pytest

from custom_components.nordvpn._daemon_models import ConnectionState, NordVPNStatus
from custom_components.nordvpn._proto import nordvpn_pb2 as pb
from custom_components.nordvpn._transport import NordVPNConnectionError
from custom_components.nordvpn.binary_sensor import NordVPNDaemonAvailabilitySensor
from custom_components.nordvpn.coordinator import NordVPNCoordinator, NordVPNData
from custom_components.nordvpn.sensor import (
    SENSORS,
    NordVPNAccountSensor,
    NordVPNSensor,
    NordVPNVersionSensor,
)


async def ready(coordinator, wait_until):
    await coordinator.async_refresh()
    await wait_until(lambda: coordinator.data.account is not None and coordinator.data.version is not None)


async def test_initial_diagnostics_and_metadata(hass, entry, client, daemon, wait_until):
    coordinator = NordVPNCoordinator(hass, entry, client)
    await ready(coordinator, wait_until)
    login = NordVPNAccountSensor(coordinator)
    version = NordVPNVersionSensor(coordinator)
    availability = NordVPNDaemonAvailabilitySensor(coordinator)
    assert login.native_value == "logged_in"
    assert login.extra_state_attributes == {
        "email": "owner@example.test",
        "username": "owner",
        "subscription_status": "active",
        "subscription_expires_at": "2027-12-01T00:00:00Z",
        "mfa_status": "enabled",
        "created_on": "2020-01-01T00:00:00Z",
        "dedicated_ip_status": "inactive",
        "dedicated_server_status": "inactive",
    }
    assert version.native_value == "6.1.0"
    assert version.extra_state_attributes == {"update_available": True}
    assert availability.available and availability.is_on
    assert login.available and version.available
    assert login.entity_category == version.entity_category == availability.entity_category == "diagnostic"
    assert availability.device_class == "connectivity"
    assert coordinator.update_interval is None
    assert {"IsLoggedIn", "AccountInfo", "Ping"} <= set(daemon.calls)
    await coordinator.async_shutdown()


async def test_logged_out_snapshot_never_requests_account(hass, entry, client, daemon, wait_until):
    daemon.logged_in = False
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    await wait_until(lambda: coordinator.data.logged_in is False)
    login = NordVPNAccountSensor(coordinator)
    assert login.native_value == "logged_out" and login.available
    assert login.extra_state_attributes == {}
    assert "AccountInfo" not in daemon.calls
    await coordinator.async_shutdown()


async def test_logout_clears_attributes_immediately_and_login_refreshes_them(hass, entry, client, daemon, wait_until):
    coordinator = NordVPNCoordinator(hass, entry, client)
    await ready(coordinator, wait_until)
    login = NordVPNAccountSensor(coordinator)
    reads = daemon.calls.count("IsLoggedIn")
    daemon.push_login(False)
    await wait_until(lambda: login.native_value == "logged_out")
    assert login.extra_state_attributes == {}
    assert daemon.calls.count("IsLoggedIn") == reads
    daemon.account_details["email"] = "new@example.test"
    daemon.push_login(True)
    await wait_until(lambda: login.extra_state_attributes.get("email") == "new@example.test")
    assert login.native_value == "logged_in"
    await coordinator.async_shutdown()


async def test_slow_account_read_cannot_resurrect_logout_or_block_connection_push(hass, entry, client, daemon, wait_until):
    coordinator = NordVPNCoordinator(hass, entry, client)
    daemon.account_delay = 1
    await coordinator.async_refresh()
    await wait_until(lambda: "AccountInfo" in daemon.calls)
    daemon.push_login(False)
    daemon.push_state(pb.PAUSED)
    await wait_until(lambda: coordinator.data.status.state == "paused", seconds=0.2)
    assert coordinator.data.logged_in is False
    assert coordinator.data.account is None
    # Finish the stale read without waiting for its artificial delay.
    await coordinator.async_shutdown()
    assert coordinator._account_task is None


async def test_completed_stale_account_read_does_not_overwrite_logout(hass, entry, client, daemon, wait_until):
    daemon.account_delay = 0.04
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    await wait_until(lambda: "AccountInfo" in daemon.calls)
    daemon.push_login(False)
    await wait_until(lambda: coordinator.data.logged_in is False)
    await coordinator._account_task
    assert coordinator.data.account is None
    assert coordinator.data.logged_in is False
    await coordinator.async_shutdown()


async def test_subscription_event_refreshes_account_attributes(hass, entry, client, daemon, wait_until):
    coordinator = NordVPNCoordinator(hass, entry, client)
    await ready(coordinator, wait_until)
    daemon.account_details["mfa_status"] = pb.DISABLED
    daemon.push_account("2028-01-01T00:00:00Z")
    await wait_until(lambda: coordinator.data.account is not None and coordinator.data.account.mfa_status == "disabled")
    assert coordinator.data.account.subscription_expires_at == "2028-01-01T00:00:00Z"
    assert daemon.calls.count("AccountInfo") == 2
    await coordinator.async_shutdown()


async def test_version_event_refreshes_version_without_polling(hass, entry, client, daemon, wait_until):
    coordinator = NordVPNCoordinator(hass, entry, client)
    await ready(coordinator, wait_until)
    daemon.version_minor = 2
    daemon.version_code = 1000
    daemon.push_version()
    await wait_until(lambda: coordinator.data.version.version == "6.2.0")
    assert coordinator.data.version.update_available is False
    reads = list(daemon.calls)
    for _ in range(3):
        await coordinator.monitoring.async_refresh()
        await coordinator.async_refresh()
    assert daemon.calls == reads
    await coordinator.async_shutdown()


async def test_daemon_availability_goes_off_and_recovers_from_stream(hass, entry, client, daemon, wait_until, monkeypatch):
    from custom_components.nordvpn import coordinator as module

    monkeypatch.setattr(module, "_RECONNECT_INITIAL_DELAY", 0.02)
    coordinator = NordVPNCoordinator(hass, entry, client)
    await ready(coordinator, wait_until)
    availability = NordVPNDaemonAvailabilitySensor(coordinator)
    login = NordVPNAccountSensor(coordinator)
    version = NordVPNVersionSensor(coordinator)
    daemon.subscription_error = grpc.StatusCode.UNAVAILABLE
    daemon.publish(grpc.StatusCode.UNAVAILABLE)
    await wait_until(lambda: not availability.is_on)
    assert availability.available
    assert not login.available and not version.available
    daemon.version_minor = 2
    daemon.logged_in = False
    daemon.subscription_error = None
    await wait_until(lambda: availability.is_on)
    await wait_until(
        lambda: coordinator.data.logged_in is False and coordinator.data.version is not None and coordinator.data.version.version == "6.2.0"
    )
    assert login.extra_state_attributes == {}
    assert version.available
    await coordinator.async_shutdown()


@pytest.mark.parametrize("kind", ["login", "account", "version"])
async def test_diagnostic_failures_are_isolated(hass, entry, client, daemon, wait_until, kind):
    setattr(daemon, f"{kind}_error", grpc.StatusCode.UNAVAILABLE)
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    await wait_until(lambda: coordinator._account_task.done() and coordinator._version_task.done())
    assert coordinator.last_update_success
    assert NordVPNDaemonAvailabilitySensor(coordinator).is_on
    assert NordVPNSensor(coordinator, next(item for item in SENSORS if item.key == "status")).available
    login = NordVPNAccountSensor(coordinator)
    version = NordVPNVersionSensor(coordinator)
    if kind == "login":
        assert not login.available and version.available
    elif kind == "account":
        assert login.available and login.extra_state_attributes == {} and version.available
    else:
        assert login.available and not version.available
    await coordinator.async_shutdown()


@pytest.mark.parametrize(
    "state",
    [
        ConnectionState.DISCONNECTED,
        ConnectionState.CONNECTING,
        ConnectionState.PAUSED,
        ConnectionState.UNKNOWN,
    ],
)
async def test_missing_values_are_unavailable_for_every_sensor(hass, entry, client, state):
    coordinator = NordVPNCoordinator(hass, entry, client)
    from custom_components.nordvpn._daemon_models import NordVPNSettings
    from custom_components.nordvpn.monitoring import NordVPNMeasurements

    coordinator.async_set_updated_data(NordVPNData(NordVPNStatus(state), NordVPNSettings(None)))
    coordinator.monitoring.async_set_updated_data(NordVPNMeasurements())
    for description in SENSORS:
        sensor = NordVPNSensor(coordinator, description)
        assert sensor.available is (description.key == "status" and state != ConnectionState.UNKNOWN)
        assert sensor.extra_state_attributes == {}
    assert not NordVPNAccountSensor(coordinator).available
    assert not NordVPNVersionSensor(coordinator).available
    await coordinator.async_shutdown()


async def test_zero_measurements_are_available(hass, entry, client):
    from custom_components.nordvpn._daemon_models import NordVPNSettings
    from custom_components.nordvpn.monitoring import NordVPNMeasurements

    coordinator = NordVPNCoordinator(hass, entry, client)
    coordinator.async_set_updated_data(NordVPNData(NordVPNStatus(ConnectionState.CONNECTED), NordVPNSettings("NordLynx")))
    coordinator.monitoring.async_set_updated_data(NordVPNMeasurements(0, 0, 0))
    sensor = NordVPNSensor(coordinator, next(item for item in SENSORS if item.key == "status"))
    assert sensor.available
    assert sensor.extra_state_attributes == {"tx_bytes": 0, "rx_bytes": 0, "uptime": 0}
    await coordinator.async_shutdown()


@pytest.mark.parametrize("code", [1000, 3020])
async def test_account_metadata_result_codes_and_unknown_mfa(client, daemon, code):
    daemon.account_code = code
    daemon.account_details["mfa_status"] = pb.UNKNOWN
    account = await client.async_get_account()
    assert account.subscription_status == ("active" if code == 1000 else "inactive")
    assert account.mfa_status is None


@pytest.mark.parametrize("code", [0, 3000, 3054, 9999])
async def test_rejected_account_result(client, daemon, code):
    daemon.account_code = code
    with pytest.raises(NordVPNConnectionError, match=f"application code {code}"):
        await client.async_get_account()


async def test_version_metadata_and_rejected_responses(client, daemon):
    daemon.version_code = 1000
    daemon.version_metadata = "build.123"
    assert (await client.async_get_version()).version == "6.1.0+build.123"
    daemon.version_code = 9999
    with pytest.raises(NordVPNConnectionError, match="application code 9999"):
        await client.async_get_version()
    daemon.login_status_code = 4
    with pytest.raises(NordVPNConnectionError, match="application code 4"):
        await client.async_get_login_status()


async def test_closed_diagnostic_client(client):
    await client.async_close()
    for read in (
        client.async_get_login_status,
        client.async_get_account,
        client.async_get_version,
    ):
        with pytest.raises(NordVPNConnectionError, match="closed"):
            await read()


async def test_native_ha_unavailable_states_and_diagnostic_entities(hass, daemon, wait_until):
    from homeassistant import config_entries

    result = await hass.config_entries.flow.async_init(
        "nordvpn",
        context={"source": config_entries.SOURCE_USER},
        data={"socket_path": daemon.socket_path},
    )
    await hass.async_block_till_done()
    entry = result["result"]
    await wait_until(lambda: hass.states.get("sensor.nordvpn_account").state == "logged_in")
    assert hass.states.get("sensor.nordvpn_connection_city") is None
    assert hass.states.get("sensor.nordvpn_connection_rx_bytes") is None
    assert hass.states.get("sensor.nordvpn_connection_uptime") is None
    status = hass.states.get("sensor.nordvpn_connection")
    assert status.state == "disconnected"
    assert "city" not in status.attributes
    assert "rx_bytes" not in status.attributes
    assert "uptime" not in status.attributes
    assert hass.states.get("binary_sensor.nordvpn_daemon_availability").state == "on"
    daemon.subscription_error = grpc.StatusCode.UNAVAILABLE
    daemon.publish(grpc.StatusCode.UNAVAILABLE)
    await wait_until(lambda: hass.states.get("binary_sensor.nordvpn_daemon_availability").state == "off")
    assert hass.states.get("sensor.nordvpn_account").state == "unavailable"
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_account_default_id_and_translated_attributes(hass, daemon, wait_until):
    from homeassistant import config_entries
    from homeassistant.helpers import entity_registry, translation

    daemon.account_details.update(
        last_dedicated_ip_expires_at="2027-10-01T00:00:00Z",
        dedicated_servers_service_expires_at="2027-11-01T00:00:00Z",
    )
    result = await hass.config_entries.flow.async_init(
        "nordvpn",
        context={"source": config_entries.SOURCE_USER},
        data={"socket_path": daemon.socket_path},
    )
    entry = result["result"]
    await hass.async_block_till_done()
    entity_id = "sensor.nordvpn_account"
    await wait_until(lambda: "email" in hass.states.get(entity_id).attributes)
    assert hass.states.get(entity_id).name == "NordVPN Account"
    assert hass.states.get("sensor.nordvpn_login_status") is None
    registry = entity_registry.async_get(hass)
    assert registry.async_get(entity_id).unique_id == f"{entry.entry_id}_login_status"
    assert registry.async_get(entity_id).translation_key == "account"
    translations = await translation.async_get_translations(hass, "en", "entity", {"nordvpn"})
    labels = {
        "email": "Account Email",
        "username": "Account Username",
        "subscription_status": "Account Subscription status",
        "subscription_expires_at": "Account Subscription expires at",
        "mfa_status": "Account MFA status",
        "created_on": "Account Created on",
        "dedicated_ip_status": "Account Dedicated IP status",
        "dedicated_ip_expires_at": "Account Dedicated IP expires at",
        "dedicated_server_status": "Account Dedicated server status",
        "dedicated_server_expires_at": "Account Dedicated server expires at",
    }
    attributes = hass.states.get(entity_id).attributes
    for key, label in labels.items():
        assert key in attributes
        assert translations[f"component.nordvpn.entity.sensor.account.state_attributes.{key}.name"] == label
    assert attributes["mfa_status"] == "enabled"
    assert attributes["dedicated_ip_status"] == "inactive"
    for key in [
        "subscription_status",
        "dedicated_ip_status",
        "dedicated_server_status",
    ]:
        for value in ["active", "inactive"]:
            assert translations[f"component.nordvpn.entity.sensor.account.state_attributes.{key}.state.{value}"] == value.capitalize()
    assert translations["component.nordvpn.entity.sensor.account.state_attributes.mfa_status.state.enabled"] == "Enabled"
    assert translations["component.nordvpn.entity.sensor.account.state_attributes.mfa_status.state.disabled"] == "Disabled"
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_existing_login_sensor_id_is_preserved(hass, daemon, wait_until):
    from homeassistant import config_entries
    from homeassistant.helpers import entity_registry

    result = await hass.config_entries.flow.async_init(
        "nordvpn",
        context={"source": config_entries.SOURCE_USER},
        data={"socket_path": daemon.socket_path},
    )
    entry = result["result"]
    await hass.async_block_till_done()
    registry = entity_registry.async_get(hass)
    original = registry.async_get("sensor.nordvpn_account")
    # Recreate an existing installation's registered ID using HA's native API.
    registry.async_update_entity(original.entity_id, new_entity_id="sensor.nordvpn_login_status")
    await hass.async_block_till_done()
    assert await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    await wait_until(lambda: hass.states.get("sensor.nordvpn_login_status").state == "logged_in")
    current = registry.async_get("sensor.nordvpn_login_status")
    assert current.unique_id == original.unique_id == f"{entry.entry_id}_login_status"
    assert current.translation_key == "account"
    assert hass.states.get("sensor.nordvpn_login_status").name == "NordVPN Account"
    assert hass.states.get("sensor.nordvpn_account") is None
    assert len(entity_registry.async_entries_for_config_entry(registry, entry.entry_id)) == 27
    assert await hass.config_entries.async_unload(entry.entry_id)
