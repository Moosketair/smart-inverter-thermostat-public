"""Allowlisted diagnostics; no source identifiers or raw state attributes."""

from dataclasses import replace
from typing import Any

from homeassistant.core import HomeAssistant
from homeassistant.util import dt as dt_util

from .airflow import AIRFLOW_ROLES, private_mode
from .coordinator import ObservationCoordinator, SITConfigEntry
from .observation import source_max_ages
from .source_trust import source_view


def _redact_labels(value):
    if isinstance(value, tuple):
        return [_redact_labels(label) for label in value]
    return "<redacted>" if value is not None and private_mode(value) else value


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
        "schema_version": 4,
        "observation_only": True,
        "runtime_available": runtime_available,
        "entry_state": entry.state.value,
        "capabilities": {},
        "samples": {},
        "source_max_age_seconds": source_max_ages(entry.data, entry.options),
        "physical_freshness_known": False,
        "privacy_scope": "sit_payload_only_not_anonymous_ha_download",
    }
    if not runtime_available:
        return result
    now = dt_util.utcnow()
    samples = {}
    airflow = {}
    evaluated_samples = {}
    for key, sample in coordinator.data.items():
        last_report = coordinator.last_reports.get(key)
        last_value, last_unit = coordinator.last_values.get(key, (None, None, None))[:2]
        age = coordinator.max_ages[coordinator.field_for_role(key)]
        # Diagnostics may run before the next age wake; evaluate against the
        # current clock without publishing or adding an observation.
        evaluated = replace(sample, observed_at=now).with_report(
            sample.reported_at, age
        )
        evaluated_samples[key] = evaluated
        samples[key] = {
            **evaluated.health(),
            "reading_status": source_view(key, evaluated).status.value,
            "report_evidence": "observed_ha_write" if sample.reported_at else "none",
            "report_evidence_kind": coordinator.report_evidence(key, sample),
            "value": sample.value,
            "unit": sample.unit,
            "last_known_value": last_value,
            "last_known_unit": last_unit,
            "last_known_provenance": "ha_cached_state"
            if last_value is not None
            else None,
            "last_relevant_report_at": last_report.at.isoformat()
            if last_report
            else None,
            "last_relevant_report_age_seconds": (now - last_report.at).total_seconds()
            if last_report
            else None,
            "last_relevant_report_value": last_report.signature[0]
            if last_report
            else None,
            "last_relevant_report_unit": last_report.unit if last_report else None,
            "last_relevant_report_evidence_kind": last_report.kind
            if last_report
            else None,
            "max_age_seconds": age,
            "observed_at": sample.observed_at.isoformat(),
            "age_seconds": sample.report_age(now),
        }
        if key in AIRFLOW_ROLES:
            setting = samples.pop(key)
            for name in ("value", "last_known_value", "last_relevant_report_value"):
                setting[name] = _redact_labels(setting[name])
            airflow[key] = setting
    result.update(
        {
            "capabilities": coordinator.capabilities,
            "samples": samples,
            "airflow": {
                "semantics": "ha_declared_settings_and_capabilities",
                "physical_fan_speed": None,
                "physical_louver_orientation": None,
                "samples": airflow,
            },
            "source_health": coordinator.health_status_for(evaluated_samples),
            "report_activity": {
                "scope": "current_runtime_callbacks_not_device_messages",
                "deliveries_by_source_role": dict(coordinator.source_deliveries),
                "runtime_decisions_by_role": {
                    role: dict(counts)
                    for role, counts in coordinator.runtime_reports.items()
                },
            },
            "topology": {
                "splits": 1,
                "zones": 1,
                "outdoor_groups": 1,
                "thermal_sources": len(coordinator.topology.sources),
            },
        }
    )
    if coordinator.history:
        result["history"] = {
            **await coordinator.history.statistics(),
            "event_cache": coordinator.event_cache_statistics,
            "queue_length": len(coordinator.history.queue),
            "airflow_queue_length": sum(coordinator.history._airflow_counts.values()),
            "collecting": not coordinator.history.closed,
            "import": dict(coordinator.history.importer.status),
        }
    if coordinator.conflicted_meters:
        result["meter_ownership_conflicts"] = sorted(coordinator.conflicted_meters)
    return result
