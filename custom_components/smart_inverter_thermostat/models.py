"""Small domain structures, independent of Home Assistant and all I/O."""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Split:
    """A split belongs to exactly one physical group and one thermal zone."""

    id: str
    climate_entity_id: str
    group_id: str
    zone_id: str


@dataclass(frozen=True, slots=True)
class OutdoorGroup:
    """Electrical metering belongs to the physical group, never to a split."""

    id: str
    split_ids: tuple[str, ...]
    power_entity_id: str | None = None


@dataclass(frozen=True, slots=True)
class ThermalZone:
    """Minimal one-probe zone; multi-probe processing is not implemented."""

    id: str
    split_ids: tuple[str, ...]
    room_entity_id: str


@dataclass(frozen=True, slots=True)
class ThermalSource:
    """Future read-only supplementary heating source, without inference."""

    id: str
    zone_ids: tuple[str, ...]
    source_type: str


@dataclass(frozen=True, slots=True)
class Topology:
    """Minimal topology, ready to describe shared physical groups."""

    split: Split
    group: OutdoorGroup
    zone: ThermalZone
    sources: tuple[ThermalSource, ...] = ()
