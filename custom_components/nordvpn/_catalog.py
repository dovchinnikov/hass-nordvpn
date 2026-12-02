# GPLv3; attribution terms: see NOTICE.md.

"""Maintain the daemon's protocol-specific destination catalogs."""

from dataclasses import dataclass

from ._daemon_models import NordVPNLocation, NordVPNServer, NordVPNServerGroup


@dataclass(frozen=True)
class NordVPNLocations:
    """A protocol-specific catalog and cities for the selected country."""

    protocol: str
    countries: tuple[NordVPNLocation, ...]
    city_country: str | None = None
    cities: tuple[NordVPNLocation, ...] | None = ()

    def country(self, value: str | None) -> NordVPNLocation | None:
        return next((item for item in self.countries if item.matches(value)), None)


@dataclass(frozen=True)
class NordVPNServers:
    """Catalog of protocol-compatible named servers and advertised groups."""

    protocol: str
    entries: tuple[NordVPNServer, ...] | None
    advertised_groups: frozenset[NordVPNServerGroup]
