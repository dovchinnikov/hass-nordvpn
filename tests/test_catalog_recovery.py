# GPLv3; attribution terms: see NOTICE.md.

"""Recover only missing catalog data while the request is current."""

import asyncio

import grpc
import pytest

from custom_components.nordvpn import coordinator as coordinator_module
from custom_components.nordvpn._proto import nordvpn_pb2 as pb
from custom_components.nordvpn._transport import NordVPNConnectionError
from custom_components.nordvpn.coordinator import NordVPNCoordinator


@pytest.fixture
def paused_retries(monkeypatch):
    waiting = set()
    release = asyncio.Event()

    async def wait(requested, delay):
        waiting.add(requested)
        await release.wait()

    monkeypatch.setattr(coordinator_module, "_async_wait_for_catalog_retry", wait)
    return waiting, release


@pytest.fixture
def long_backoff(monkeypatch):
    waiting = set()
    wait_for_retry = coordinator_module._async_wait_for_catalog_retry

    async def wait(requested, delay):
        waiting.add(requested)
        await wait_for_retry(requested, delay)

    monkeypatch.setattr(coordinator_module, "_CATALOG_RETRY_DELAYS", (60.0,))
    monkeypatch.setattr(coordinator_module, "_async_wait_for_catalog_retry", wait)
    return waiting


def named_servers(daemon):
    daemon.servers_by_protocol[daemon.protocol] = pb.ServersResponse(
        servers=pb.ServersMap(
            servers_by_country=[
                pb.ServerCountry(
                    country_code="NL",
                    country_name="Netherlands",
                    cities=[
                        pb.ServerCity(
                            city_name="Amsterdam",
                            servers=[
                                pb.Server(
                                    id=1,
                                    host_name="nl1.nordvpn.com",
                                    server_groups=[pb.STANDARD_VPN_SERVERS],
                                ),
                            ],
                        ),
                    ],
                ),
            ]
        )
    )


async def test_catalogs_recover_after_early_startup_subscription(hass, entry, client, daemon, wait_until, paused_retries):
    waiting, release = paused_retries
    daemon.country_names = []
    daemon.group_names = ["Dedicated_Server"]
    daemon.servers_by_protocol[daemon.protocol] = pb.ServersResponse(error=pb.FILTER_SERVERS_ERROR)

    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    try:
        await wait_until(lambda: len(waiting) == 2)
        assert coordinator.subscription_available
        assert coordinator.data.location_catalog is None
        assert coordinator.data.server_catalog.entries is None
        assert coordinator.data.server_catalog.advertised_groups == {"dedicated_server"}
        daemon.push_state(pb.PAUSED)
        await wait_until(lambda: coordinator.data.status.state == "paused")

        daemon.country_names = ["Netherlands"]
        daemon.group_names.append("Standard_VPN_Servers")
        named_servers(daemon)
        release.set()
        await wait_until(lambda: coordinator._locations_task.done() and coordinator._servers_task.done())
        assert [country.tag for country in coordinator.data.location_catalog.countries] == ["Netherlands"]
        assert [server.tag for server in coordinator.data.server_catalog.entries] == ["nl1"]
        assert coordinator.data.server_catalog.advertised_groups == {
            "dedicated_server",
            "standard_vpn_servers",
        }
        assert daemon.calls.count("Countries") == 2
        assert daemon.calls.count("GetServers") == 2
        assert daemon.calls.count("Groups") == 2
        assert daemon.calls.count("SubscribeToStateChanges") == 1
    finally:
        await coordinator.async_shutdown()


async def test_city_retry_preserves_other_locations(hass, entry, client, daemon, wait_until, paused_retries, monkeypatch):
    waiting, release = paused_retries
    hass.config_entries._entries[entry.entry_id] = entry
    hass.config_entries.async_update_entry(entry, options={"country": "Netherlands"})
    daemon.setting_values["auto_connect"] = True
    daemon.auto_connect_destination = {"country": "Germany", "country_code": "DE"}
    get_cities = client.async_get_cities
    requests = []

    async def read_cities(country):
        requests.append(country)
        if country == "Netherlands" and not release.is_set():
            raise NordVPNConnectionError("Cities RPC failed")
        return await get_cities(country)

    monkeypatch.setattr(client, "async_get_cities", read_cities)
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    try:
        await wait_until(lambda: bool(waiting))
        catalog = coordinator.data.location_catalog
        assert catalog.city_country == "Netherlands"
        assert catalog.cities is None
        assert [city.tag for city in catalog.city_lists["Germany"]] == [
            "Berlin",
            "Frankfurt",
        ]
        release.set()
        await wait_until(lambda: coordinator._locations_task.done())
        assert [city.tag for city in coordinator.data.location_catalog.cities] == [
            "Amsterdam",
            "Rotterdam",
        ]
        assert requests.count("Germany") == 1
        assert requests.count("Netherlands") == 2
        assert daemon.calls.count("Countries") == 1
    finally:
        await coordinator.async_shutdown()


async def test_groups_retry_preserves_available_server_entries(hass, entry, client, daemon, wait_until, paused_retries):
    waiting, release = paused_retries
    daemon.groups_error = grpc.StatusCode.UNAVAILABLE
    named_servers(daemon)
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    try:
        await wait_until(lambda: bool(waiting))
        assert [server.tag for server in coordinator.data.server_catalog.entries] == ["nl1"]
        assert coordinator.data.server_catalog.advertised_groups == frozenset()
        daemon.groups_error = None
        release.set()
        await wait_until(lambda: coordinator._servers_task.done())
        assert coordinator.data.server_catalog.advertised_groups == {"standard_vpn_servers"}
        assert daemon.calls.count("GetServers") == 1
        assert daemon.calls.count("Groups") == 2
    finally:
        await coordinator.async_shutdown()


async def test_protocol_change_supersedes_catalog_backoff(hass, entry, client, daemon, wait_until, long_backoff):
    daemon.countries_error = daemon.servers_error = grpc.StatusCode.UNAVAILABLE
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    try:
        await wait_until(lambda: len(long_backoff) == 2)
        daemon.countries_error = daemon.servers_error = None
        daemon.push_settings(pb.VPN_PROTOCOL_NORDWHISPER)
        await wait_until(lambda: coordinator._locations_task.done() and coordinator._servers_task.done())
        assert coordinator.data.location_catalog.protocol == "NordWhisper"
        assert coordinator.data.server_catalog.protocol == "NordWhisper"
        assert daemon.calls.count("Countries") == 2
        assert daemon.calls.count("GetServers") == 2
        assert daemon.calls.count("Groups") == 2
    finally:
        await coordinator.async_shutdown()


async def test_subscription_loss_abandons_catalog_backoff_before_recovery(hass, entry, client, daemon, wait_until, long_backoff):
    daemon.countries_error = daemon.servers_error = grpc.StatusCode.UNAVAILABLE
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    try:
        await wait_until(lambda: len(long_backoff) == 2)
        daemon.subscription_error = grpc.StatusCode.UNAVAILABLE
        daemon.publish(grpc.StatusCode.UNAVAILABLE)
        await wait_until(lambda: coordinator._locations_task.done() and coordinator._servers_task.done())
        assert not coordinator.subscription_available
        assert daemon.calls.count("Countries") == 1
        assert daemon.calls.count("GetServers") == 1

        daemon.countries_error = daemon.servers_error = daemon.subscription_error = None
        await wait_until(
            lambda: (
                coordinator.data.location_catalog is not None
                and coordinator.data.server_catalog is not None
                and coordinator.data.server_catalog.entries is not None
            )
        )
        assert coordinator.subscription_available
        assert daemon.calls.count("Countries") == 2
        assert daemon.calls.count("GetServers") == 2
    finally:
        await coordinator.async_shutdown()


async def test_shutdown_cancels_catalog_backoff(hass, entry, client, daemon, wait_until, long_backoff):
    daemon.countries_error = daemon.servers_error = grpc.StatusCode.UNAVAILABLE
    coordinator = NordVPNCoordinator(hass, entry, client)
    await coordinator.async_refresh()
    await wait_until(lambda: len(long_backoff) == 2)
    locations, servers = coordinator._locations_task, coordinator._servers_task
    await coordinator.async_shutdown()
    assert locations.cancelled() and servers.cancelled()
    assert coordinator._locations_task is coordinator._servers_task is None
    assert daemon.calls.count("Countries") == 1
    assert daemon.calls.count("GetServers") == 1
