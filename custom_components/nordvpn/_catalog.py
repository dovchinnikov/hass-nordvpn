# GPLv3; attribution terms: see NOTICE.md.

"""Maintain the daemon's protocol-specific destination catalogs."""

from dataclasses import dataclass, field

from ._daemon_models import (
    NordVPNLocation,
    NordVPNServer,
    NordVPNServerGroup,
    NordVPNSettings,
    daemon_location_tag,
)


@dataclass(frozen=True)
class NordVPNLocations:
    """A protocol-specific catalog with cities for each selected country."""

    protocol: str
    countries: tuple[NordVPNLocation, ...]
    city_country: str | None = None
    city_lists: dict[str, tuple[NordVPNLocation, ...]] = field(default_factory=dict)

    def country(self, value: str | None) -> NordVPNLocation | None:
        return next((item for item in self.countries if item.matches(value)), None)

    @property
    def cities(self) -> tuple[NordVPNLocation, ...] | None:
        return () if self.city_country is None else self.city_lists.get(self.city_country)

    def auto_connect_country(self, settings: NordVPNSettings) -> NordVPNLocation | None:
        if settings.auto_connect_country is None:
            return None
        return self.country(daemon_location_tag(settings.auto_connect_country))


@dataclass(frozen=True)
class NordVPNServers:
    """Catalog of protocol-compatible named servers and advertised groups."""

    protocol: str
    entries: tuple[NordVPNServer, ...] | None
    advertised_groups: frozenset[NordVPNServerGroup]
