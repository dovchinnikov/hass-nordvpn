# GPLv3; attribution terms: see NOTICE.md.

"""Country/city controls use daemon catalogs and connect immediately."""

import asyncio

import grpc
import pytest
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError

from custom_components.nordvpn import _catalog
from custom_components.nordvpn import coordinator as coordinator_module
from custom_components.nordvpn._proto import nordvpn_pb2 as pb
from custom_components.nordvpn._transport import NordVPNConnectionError
from custom_components.nordvpn.coordinator import NordVPNCoordinator
from custom_components.nordvpn.select import NordVPNLocationSelect
from custom_components.nordvpn.switch import NordVPNConnectionSwitch


@pytest.fixture
def selection_entry(hass, entry):
    hass.config_entries._entries[entry.entry_id] = entry
    return entry


def selected(hass, entry, country, city=None):
    options = {"country": country}
    if city is not None:
        options["city"] = city
    hass.config_entries.async_update_entry(entry, options=options)


def active(daemon, country="Netherlands", city="Amsterdam"):
    daemon.state = pb.CONNECTED
    daemon.details = {
        "country": country,
        "city": city,
        "vpn_protocol": pb.VPN_PROTOCOL_NORDLYNX,
    }


async def ready(coordinator, wait_until, *, cities=True):
    await wait_until(
        lambda: (
            coordinator.data.locations is not None
            and (
                not cities
                or (
                    coordinator.data.locations.cities is not None
                    and coordinator.data.locations.city_country == coordinator.data.selected_country
                )
            )
        )
    )


async def test_catalog_names_tags_and_read_only_rpc(client, daemon):
    daemon.country_names += ["Netherlands", ""]
    countries = await client.async_get_countries()
    assert [(item.name, item.tag) for item in countries] == [
        ("Germany", "Germany"),
        ("Netherlands", "Netherlands"),
        ("United States", "United_States"),
    ]
    cities = await client.async_get_cities("United_States")
    assert [(item.name, item.tag) for item in cities] == [
        ("New York", "New_York"),
        ("Salt Lake City", "Salt_Lake_City"),
    ]
    assert countries[2].matches("United States")
    assert countries[2].matches("united_states")
    assert daemon.calls == ["Countries", "Cities"]
    assert daemon.catalog_requests[-1][1] == "United_States"


async def test_initial_controls_and_monitoring_do_not_poll_catalog(hass, selection_entry, client, daemon, wait_until):
    active(daemon)
    selected(hass, selection_entry, "Netherlands", "Amsterdam")
    coordinator = NordVPNCoordinator(hass, selection_entry, client)
    await coordinator.async_refresh()
    await ready(coordinator, wait_until)
    country = NordVPNLocationSelect(coordinator, city=False)
    city = NordVPNLocationSelect(coordinator, city=True)
    assert country.current_option == "Netherlands" and city.current_option == "Amsterdam"
    assert country.options == ["Automatic", "Germany", "Netherlands", "United States"]
    assert city.options == ["Automatic", "Amsterdam", "Rotterdam"]
    assert country.available and city.available
    assert country.entity_category is None and city.entity_category is None
    assert country.unique_id == f"{selection_entry.entry_id}_country"
    assert city.unique_id == f"{selection_entry.entry_id}_city"
    assert country.device_info == city.device_info
    assert coordinator.update_interval is None
    before = list(daemon.catalog_requests)
    await coordinator.async_refresh()
    await coordinator.monitoring.async_refresh()
    assert daemon.catalog_requests == before
    assert not daemon.connect_requests
    await coordinator.async_shutdown()


async def test_disconnected_selection_waits_for_connection_switch(hass, selection_entry, client, daemon, wait_until):
    coordinator = NordVPNCoordinator(hass, selection_entry, client)
    await coordinator.async_refresh()
    await ready(coordinator, wait_until, cities=False)
    country = NordVPNLocationSelect(coordinator, city=False)
    city = NordVPNLocationSelect(coordinator, city=True)
    assert country.available and country.current_option == "Automatic"
    assert city.available and city.current_option == "Automatic"
    await country.async_select_option("Netherlands")
    await wait_until(lambda: city.available)
    await city.async_select_option("Rotterdam")
    assert country.current_option == "Netherlands" and city.current_option == "Rotterdam"
    assert not daemon.connect_requests
    assert dict(selection_entry.options) == {
        "country": "Netherlands",
        "city": "Rotterdam",
    }
    switch = NordVPNConnectionSwitch(coordinator)
    assert not switch.is_on
    await switch.async_turn_on()
    assert daemon.connect_requests == ["Netherlands Rotterdam"]
    assert not switch.is_on
    active(daemon, "Netherlands", "Rotterdam")
    daemon.push_state(pb.CONNECTED)
    await wait_until(lambda: switch.is_on)
    assert country.current_option == "Netherlands" and city.current_option == "Rotterdam"
    await coordinator.async_shutdown()


@pytest.mark.parametrize("state", [pb.PAUSED, pb.CONNECTING])
async def test_non_connected_selection_does_not_start_or_resume(hass, selection_entry, client, daemon, wait_until, state):
    daemon.state = state
    coordinator = NordVPNCoordinator(hass, selection_entry, client)
    await coordinator.async_refresh()
    await ready(coordinator, wait_until, cities=False)
    await coordinator.async_select_location("Germany", city=False)
    await ready(coordinator, wait_until)
    await coordinator.async_select_location("Berlin", city=True)
    assert not daemon.connect_requests
    assert coordinator.data.status.state != "connected"
    await coordinator.async_shutdown()


@pytest.mark.parametrize(
    ("is_city", "option", "tag"),
    [
        (False, "United States", "United_States"),
        (False, "Automatic", ""),
        (True, "Automatic", "United_States"),
        (True, "Salt Lake City", "United_States Salt_Lake_City"),
    ],
)
async def test_accepted_selection_changes_preference_without_guessing_location(
    hass, selection_entry, client, daemon, wait_until, is_city, option, tag
):
    active(daemon, "United States", "New York")
    selected(hass, selection_entry, "United_States", "New_York")
    coordinator = NordVPNCoordinator(hass, selection_entry, client)
    await coordinator.async_refresh()
    await ready(coordinator, wait_until)
    entity = NordVPNLocationSelect(coordinator, city=is_city)
    before = coordinator.data.status
    await entity.async_select_option(option)
    assert daemon.connect_requests == [tag]
    assert coordinator.data.status == before
    assert entity.current_option == option
    assert "Disconnect" not in daemon.calls
    await coordinator.async_shutdown()


async def test_city_selection_requires_selected_country_and_valid_catalog(hass, selection_entry, client, daemon, wait_until):
    coordinator = NordVPNCoordinator(hass, selection_entry, client)
    await coordinator.async_refresh()
    await ready(coordinator, wait_until, cities=False)
    with pytest.raises(HomeAssistantError):
        await coordinator.async_select_location("Amsterdam", city=True)
    with pytest.raises(HomeAssistantError):
        await coordinator.async_select_location("Atlantis", city=False)
    await coordinator.async_select_location("Netherlands", city=False)
    await ready(coordinator, wait_until)
    active(daemon, "Germany", "Berlin")
    daemon.push_state(pb.CONNECTED)
    await wait_until(lambda: coordinator.data.status.country == "Germany")
    with pytest.raises(HomeAssistantError):
        await coordinator.async_select_location("New York", city=True)
    assert not daemon.connect_requests
    await coordinator.async_shutdown()


@pytest.mark.parametrize("is_city", [False, True])
async def test_rejected_connect_preserves_reported_location(hass, selection_entry, client, daemon, wait_until, is_city):
    active(daemon)
    daemon.connect_codes = [3000]
    selected(hass, selection_entry, "Netherlands", "Amsterdam")
    coordinator = NordVPNCoordinator(hass, selection_entry, client)
    await coordinator.async_refresh()
    await ready(coordinator, wait_until)
    entity = NordVPNLocationSelect(coordinator, city=is_city)
    with pytest.raises(HomeAssistantError):
        await entity.async_select_option("Rotterdam" if is_city else "Germany")
    assert entity.current_option == ("Amsterdam" if is_city else "Netherlands")
    assert coordinator.last_update_success
    await coordinator.async_shutdown()


@pytest.mark.parametrize("method", ["countries", "cities"])
@pytest.mark.parametrize("code", [0, 3004, 9999])
async def test_catalog_application_errors(client, daemon, method, code):
    setattr(daemon, method + "_code", code)
    with pytest.raises(NordVPNConnectionError, match=str(code)):
        if method == "countries":
            await client.async_get_countries()
        else:
            await client.async_get_cities("Netherlands")


async def test_empty_country_list_is_unavailable_but_empty_cities_valid(client, daemon):
    daemon.country_names = []
    with pytest.raises(NordVPNConnectionError, match="no countries"):
        await client.async_get_countries()
    daemon.city_names = {}
    assert await client.async_get_cities("Netherlands") == ()


@pytest.mark.parametrize("method", ["countries", "cities"])
async def test_catalog_failure_isolated_from_connection(hass, selection_entry, client, daemon, wait_until, method, monkeypatch):
    delays = (0.01, 0.02)
    monkeypatch.setattr(_catalog, "_CATALOG_RETRY_DELAYS", delays)
    active(daemon)
    setattr(daemon, method + "_error", grpc.StatusCode.UNAVAILABLE)
    selected(hass, selection_entry, "Netherlands", "Amsterdam")
    coordinator = NordVPNCoordinator(hass, selection_entry, client)
    await coordinator.async_refresh()
    await wait_until(lambda: coordinator._catalog._locations_task.done())
    assert coordinator.last_update_success
    assert NordVPNConnectionSwitch(coordinator).is_on
    assert not NordVPNLocationSelect(coordinator, city=True).available
    assert NordVPNLocationSelect(coordinator, city=False).available is (method == "cities")
    assert daemon.calls.count(method.title()) == 1 + len(delays)
    await coordinator.async_shutdown()


async def test_protocol_change_discards_stale_countries(hass, selection_entry, client, daemon, wait_until):
    active(daemon)
    daemon.countries_delay = 0.05
    selected(hass, selection_entry, "Netherlands", "Amsterdam")
    coordinator = NordVPNCoordinator(hass, selection_entry, client)
    await coordinator.async_refresh()
    await wait_until(lambda: "Countries" in daemon.calls)
    daemon.country_names = ["Germany"]
    daemon.push_settings(pb.VPN_PROTOCOL_OPENVPN_TCP)
    await wait_until(lambda: coordinator.data.settings.protocol == "OpenVPN (TCP)")
    await wait_until(lambda: coordinator.data.locations is not None and coordinator.data.locations.protocol == "OpenVPN (TCP)")
    country = NordVPNLocationSelect(coordinator, city=False)
    assert country.options == ["Automatic", "Germany"]
    assert country.current_option is None
    assert not NordVPNLocationSelect(coordinator, city=True).available
    assert daemon.calls.count("Countries") == 2
    await coordinator.async_shutdown()


async def test_slow_city_read_does_not_block_push_or_apply_old_country(hass, selection_entry, client, daemon, wait_until):
    active(daemon)
    daemon.cities_delay = 0.05
    selected(hass, selection_entry, "Netherlands", "Amsterdam")
    coordinator = NordVPNCoordinator(hass, selection_entry, client)
    await coordinator.async_refresh()
    await wait_until(lambda: "Cities" in daemon.calls)
    country = NordVPNLocationSelect(coordinator, city=False)
    city = NordVPNLocationSelect(coordinator, city=True)
    assert country.available and not city.available
    await country.async_select_option("United States")
    await wait_until(lambda: country.current_option == "United States")
    assert not city.available and city.options == ["Automatic"]
    await wait_until(lambda: city.available)
    assert city.current_option == "Automatic"
    assert coordinator.data.status.city == "Amsterdam"
    assert city.options == ["Automatic", "New York", "Salt Lake City"]
    assert [r[1] for r in daemon.catalog_requests if r[0] == "Cities"] == [
        "Netherlands",
        "United_States",
    ]
    await coordinator.async_shutdown()


async def test_subscription_recovery_refreshes_catalog(hass, selection_entry, client, daemon, wait_until, monkeypatch):
    monkeypatch.setattr(coordinator_module, "_RECONNECT_INITIAL_DELAY", 0.02)
    active(daemon)
    selected(hass, selection_entry, "Netherlands", "Amsterdam")
    coordinator = NordVPNCoordinator(hass, selection_entry, client)
    await coordinator.async_refresh()
    await ready(coordinator, wait_until)
    country = NordVPNLocationSelect(coordinator, city=False)
    daemon.subscription_error = grpc.StatusCode.UNAVAILABLE
    daemon.publish(grpc.StatusCode.UNAVAILABLE)
    await wait_until(lambda: not country.available)
    daemon.country_names = ["Netherlands"]
    daemon.subscription_error = None
    await wait_until(lambda: country.available and country.options == ["Automatic", "Netherlands"])
    assert daemon.calls.count("Countries") == 2
    await coordinator.async_shutdown()


async def test_shutdown_cancels_pending_catalog_read(hass, selection_entry, client, daemon, wait_until):
    daemon.countries_delay = 60
    coordinator = NordVPNCoordinator(hass, selection_entry, client)
    await coordinator.async_refresh()
    await wait_until(lambda: "Countries" in daemon.calls)
    task = coordinator._catalog._locations_task
    await coordinator.async_shutdown()
    assert task.done() and coordinator._catalog._locations_task is None


async def test_location_commands_share_connection_lock(hass, selection_entry, client, daemon, wait_until):
    daemon.stream_delay = 0.01
    active(daemon)
    coordinator = NordVPNCoordinator(hass, selection_entry, client)
    await coordinator.async_refresh()
    await ready(coordinator, wait_until, cities=False)
    await asyncio.gather(
        coordinator.async_select_location("Germany", city=False),
        coordinator.async_set_connected(False),
    )
    assert [call for call in daemon.calls if call in {"Connect", "Disconnect"}] == [
        "Connect",
        "Disconnect",
    ]
    await coordinator.async_shutdown()


async def test_busy_daemon_is_not_a_successful_destination_change(hass, selection_entry, client, daemon, wait_until):
    daemon.connect_codes = [2000]
    active(daemon)
    coordinator = NordVPNCoordinator(hass, selection_entry, client)
    await coordinator.async_refresh()
    await ready(coordinator, wait_until, cities=False)
    with pytest.raises(HomeAssistantError) as error:
        await coordinator.async_select_location("Automatic", city=False)
    assert "already in progress" in error.value.translation_placeholders["error"]
    assert coordinator.data.status.state == "connected"
    await coordinator.async_shutdown()


async def test_selection_queued_while_off_does_not_switch_later(hass, selection_entry, client, daemon, wait_until):
    coordinator = NordVPNCoordinator(hass, selection_entry, client)
    await coordinator.async_refresh()
    await ready(coordinator, wait_until, cities=False)
    await coordinator._command_lock.acquire()
    task = asyncio.create_task(coordinator.async_select_location("Germany", city=False))
    await asyncio.sleep(0)
    active(daemon)
    daemon.push_state(pb.CONNECTED)
    await wait_until(lambda: coordinator.data.status.state == "connected")
    coordinator._command_lock.release()
    await task
    assert not daemon.connect_requests
    assert coordinator.data.selected_country == "Germany"
    assert coordinator.data.status.country == "Netherlands"
    await coordinator.async_shutdown()


async def test_country_change_clears_city_and_automatic_clears_selection(hass, selection_entry, client, daemon, wait_until):
    coordinator = NordVPNCoordinator(hass, selection_entry, client)
    await coordinator.async_refresh()
    await ready(coordinator, wait_until, cities=False)
    await coordinator.async_select_location("Netherlands", city=False)
    await ready(coordinator, wait_until)
    await coordinator.async_select_location("Rotterdam", city=True)
    await coordinator.async_select_location("Germany", city=False)
    assert coordinator.data.selected_city is None
    await coordinator.async_select_location("Automatic", city=False)
    assert dict(selection_entry.options) == {}
    assert not daemon.connect_requests
    await coordinator.async_shutdown()


async def test_unavailable_saved_destination_cannot_connect_silently(hass, selection_entry, client, daemon, wait_until):
    coordinator = NordVPNCoordinator(hass, selection_entry, client)
    await coordinator.async_refresh()
    await ready(coordinator, wait_until, cities=False)
    await coordinator.async_select_location("United States", city=False)
    daemon.country_names = ["Germany"]
    daemon.push_settings(pb.VPN_PROTOCOL_OPENVPN_TCP)
    await wait_until(lambda: coordinator.data.locations is not None and coordinator.data.locations.protocol == "OpenVPN (TCP)")
    assert NordVPNLocationSelect(coordinator, city=False).current_option is None
    with pytest.raises(HomeAssistantError):
        await coordinator.async_set_connected(True)
    assert not daemon.connect_requests
    await coordinator.async_shutdown()


async def test_native_ha_location_controls(hass, daemon, wait_until):
    from homeassistant import config_entries
    from homeassistant.helpers import entity_registry

    result = await hass.config_entries.flow.async_init(
        "nordvpn",
        context={"source": config_entries.SOURCE_USER},
        data={"socket_path": daemon.socket_path},
    )
    await hass.async_block_till_done()
    entry = result["result"]
    country, city = "select.nordvpn_country", "select.nordvpn_city"
    await wait_until(lambda: hass.states.get(country).state == "Automatic")
    assert hass.states.get(city).state == "Automatic"
    registry = entity_registry.async_get(hass)
    assert registry.async_get(country).entity_category is None
    await hass.services.async_call(
        "select",
        "select_option",
        {"entity_id": country, "option": "United States"},
        blocking=True,
    )
    await wait_until(
        lambda: entry.runtime_data.data.locations.city_country == "United_States" and entry.runtime_data.data.locations.cities is not None
    )
    await wait_until(lambda: hass.states.get(city).state == "Automatic")
    await hass.services.async_call(
        "select",
        "select_option",
        {"entity_id": city, "option": "Salt Lake City"},
        blocking=True,
    )
    assert hass.states.get(country).state == "United States"
    assert hass.states.get(city).state == "Salt Lake City"
    assert not daemon.connect_requests
    assert await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    await wait_until(lambda: hass.states.get(city).state == "Salt Lake City")
    assert not daemon.connect_requests
    assert dict(entry.options) == {"country": "United_States", "city": "Salt_Lake_City"}
    daemon.details = {
        "country": "United States",
        "city": "Salt Lake City",
        "vpn_protocol": pb.VPN_PROTOCOL_NORDLYNX,
    }
    daemon.finish_state = pb.CONNECTED
    switch = registry.async_get_entity_id("switch", "nordvpn", f"{entry.entry_id}_connection")
    await hass.services.async_call("switch", "turn_on", {"entity_id": switch}, blocking=True)
    await wait_until(lambda: hass.states.get(switch).state == "on")
    assert daemon.connect_requests == ["United_States Salt_Lake_City"]
    daemon.details["city"] = "New York"
    await hass.services.async_call(
        "select",
        "select_option",
        {"entity_id": city, "option": "New York"},
        blocking=True,
    )
    await wait_until(lambda: hass.states.get(city).state == "New York")
    assert daemon.connect_requests[-1] == "United_States New_York"
    with pytest.raises(ServiceValidationError):
        await hass.services.async_call(
            "select",
            "select_option",
            {"entity_id": city, "option": "Amsterdam"},
            blocking=True,
        )
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_automatic_city_stays_selected_while_sensor_reports_amsterdam(hass, daemon, wait_until):
    from homeassistant import config_entries

    active(daemon)
    result = await hass.config_entries.flow.async_init(
        "nordvpn",
        context={"source": config_entries.SOURCE_USER},
        data={"socket_path": daemon.socket_path},
    )
    await hass.async_block_till_done()
    entry = result["result"]
    await wait_until(lambda: hass.states.get("select.nordvpn_country").state == "Automatic")
    await hass.services.async_call(
        "select",
        "select_option",
        {"entity_id": "select.nordvpn_country", "option": "Netherlands"},
        blocking=True,
    )
    await ready(entry.runtime_data, wait_until)
    daemon.finish_state = pb.CONNECTED
    daemon.details["city"] = "Rotterdam"
    await hass.services.async_call(
        "select",
        "select_option",
        {"entity_id": "select.nordvpn_city", "option": "Rotterdam"},
        blocking=True,
    )
    await wait_until(lambda: hass.states.get("sensor.nordvpn_connection").attributes.get("city") == "Rotterdam")
    daemon.details["city"] = "Amsterdam"
    await hass.services.async_call(
        "select",
        "select_option",
        {"entity_id": "select.nordvpn_city", "option": "Automatic"},
        blocking=True,
    )
    await wait_until(lambda: hass.states.get("sensor.nordvpn_connection").attributes.get("city") == "Amsterdam")
    assert hass.states.get("select.nordvpn_city").state == "Automatic"
    assert hass.states.get("select.nordvpn_country").state == "Netherlands"
    assert daemon.connect_requests[-1] == "Netherlands"
    active(daemon, "Germany", "Berlin")
    daemon.push_state(pb.CONNECTED)
    await wait_until(lambda: hass.states.get("sensor.nordvpn_connection").attributes.get("city") == "Berlin")
    assert hass.states.get("sensor.nordvpn_connection").attributes.get("country") == "Germany"
    assert hass.states.get("select.nordvpn_city").state == "Automatic"
    assert hass.states.get("select.nordvpn_country").state == "Netherlands"
    assert "Amsterdam" in hass.states.get("select.nordvpn_city").attributes["options"]
    before = list(daemon.connect_requests)
    assert await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    await ready(entry.runtime_data, wait_until)
    assert hass.states.get("select.nordvpn_city").state == "Automatic"
    assert hass.states.get("select.nordvpn_country").state == "Netherlands"
    assert daemon.connect_requests == before
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_automatic_country_and_city_are_not_overwritten_by_connection(hass, selection_entry, client, daemon, wait_until):
    active(daemon)
    selected(hass, selection_entry, "Netherlands", "Rotterdam")
    coordinator = NordVPNCoordinator(hass, selection_entry, client)
    await coordinator.async_refresh()
    await ready(coordinator, wait_until)
    country = NordVPNLocationSelect(coordinator, city=False)
    city = NordVPNLocationSelect(coordinator, city=True)
    assert city.current_option == "Rotterdam"
    assert coordinator.data.status.city == "Amsterdam"
    await country.async_select_option("Automatic")
    assert country.current_option == city.current_option == "Automatic"
    assert city.available and city.options == ["Automatic"]
    assert dict(selection_entry.options) == {}
    active(daemon, "United States", "New York")
    daemon.push_state(pb.CONNECTED)
    await wait_until(lambda: coordinator.data.status.country == "United States")
    assert country.current_option == city.current_option == "Automatic"
    await city.async_select_option("Automatic")
    assert daemon.connect_requests[-1] == ""
    assert dict(selection_entry.options) == {}
    await coordinator.async_shutdown()
