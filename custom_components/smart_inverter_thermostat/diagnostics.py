"""Allowlisted diagnostics; no source identifiers or raw state attributes."""

from typing import Any

from homeassistant.core import HomeAssistant
from homeassistant.util import dt as dt_util

from .const import CONF_MAX_AGE
from .coordinator import ObservationCoordinator, SITConfigEntry
from .observation import effective_max_age


async def async_get_config_entry_diagnostics(
    hass: HomeAssistant, entry: SITConfigEntry
) -> dict[str, Any]:
    """SIT payload only: HA adds its own envelope/filename (not anonymous)."""
    try:
        coordinator = entry.runtime_data
    except AttributeError:
        coordinator = None
    runtime_available = (
        isinstance(coordinator, ObservationCoordinator)
        and coordinator.active
        and coordinator.data is not None
    )
    result = {
        "schema_version": 3,
        "observation_only": True,
        "runtime_available": runtime_available,
        "entry_state": entry.state.value,
        "capabilities": {},
        "samples": {},
        "max_age_seconds": effective_max_age(entry.data.get(CONF_MAX_AGE)),
        "physical_freshness_known": False,
        "privacy_scope": "sit_payload_only_not_anonymous_ha_download",
    }
    if not runtime_available:
        return result
    now = dt_util.utcnow()
    samples = {}
    for key, sample in coordinator.data.items():
        samples[key] = {
            **sample.health(),
            "value": sample.value,
            "unit": sample.unit,
            "observed_at": sample.observed_at.isoformat(),
            "age_seconds": sample.report_age(now),
        }
    result.update(
        {
            "capabilities": coordinator.capabilities,
            "samples": samples,
            "source_health": coordinator.health_status,
            "topology": {
                "splits": 1,
                "zones": 1,
                "outdoor_groups": 1,
                "thermal_sources": 0,
            },
            "max_age_seconds": coordinator.max_age,
        }
    )
    if coordinator.history:
        result["history"] = {
            **await coordinator.history.statistics(),
            "queue_length": len(coordinator.history.queue),
            "collecting": not coordinator.history.closed,
            "import": dict(coordinator.history.importer.status),
        }
    return result
