"""Read and validate selected HA states; no device API or service access."""

from collections.abc import Mapping
from datetime import datetime
from typing import Any

from homeassistant.components.climate import ClimateEntityFeature
from homeassistant.core import HomeAssistant, State, valid_entity_id
from homeassistant.helpers import entity_registry as er

from .const import (
    CONF_CLIMATE,
    CONF_MAX_AGE,
    CONF_OUTDOOR,
    CONF_POWER,
    CONF_REFERENCE,
    CONF_ROOM,
    DOMAIN,
    SOURCE_FIELDS,
)
from .observation import Sample, SourceIdentity, finite_number, make_sample, normalize

HVAC_MODES = frozenset(("off", "heat", "cool", "heat_cool", "auto", "dry", "fan_only"))
HVAC_ACTIONS = frozenset(
    ("off", "heating", "cooling", "drying", "idle", "fan", "defrosting", "preheating")
)

ROLE_FIELDS = {
    "state": CONF_CLIMATE,
    "hvac_action": CONF_CLIMATE,
    "setpoint": CONF_CLIMATE,
    "target_low": CONF_CLIMATE,
    "target_high": CONF_CLIMATE,
    "internal": CONF_CLIMATE,
    "room": CONF_ROOM,
    "group_power": CONF_POWER,
    "outdoor": CONF_OUTDOOR,
    "reference": CONF_REFERENCE,
}


def sample_source(
    state: State | None,
    field: str,
    identity: SourceIdentity,
    now: datetime,
    max_age: float,
    report: datetime | None = None,
) -> dict[str, Sample]:
    """Normalize cached/event/Recorder states through the same quality gate."""
    result = {}
    # Recorder LazyState deliberately does not initialize State.domain.
    domain = state.entity_id.partition(".")[0] if state else None
    for role, key in ROLE_FIELDS.items():
        if key != field:
            continue
        kind = {
            "hvac_action": "state",
            "target_low": "setpoint",
            "target_high": "setpoint",
            "group_power": "power",
        }.get(role, role)
        attribute = {
            "hvac_action": "hvac_action",
            "setpoint": "temperature",
            "target_low": "target_temp_low",
            "target_high": "target_temp_high",
            "internal": "current_temperature",
        }.get(role)
        if role == "reference" and domain == "climate":
            attribute = "temperature"
        value = None
        unit = None
        valid = True
        if state is not None:
            value = state.attributes.get(attribute) if attribute else state.state
            unit = state.attributes.get(
                "temperature_unit" if domain == "climate" else "unit_of_measurement"
            )
            if domain == "sensor" and state.attributes.get("device_class") != (
                "power" if kind == "power" else "temperature"
            ):
                valid = False
            if (
                kind == "state"
                and value is not None
                and (
                    not isinstance(value, str)
                    or value not in (HVAC_ACTIONS if attribute else HVAC_MODES)
                )
            ):
                valid = False
                value = None
        result[role] = make_sample(
            value,
            kind=kind,
            unit=unit,
            reported_at=report or (state.last_reported if state else None),
            now=now,
            max_age=max_age,
            state=state.state if state else None,
            metadata_valid=valid,
            assumed_state=state.attributes.get("assumed_state") if state else None,
            source_identity=identity,
        )
    return result


def resolve_sources(hass: HomeAssistant, data: Mapping[str, Any]) -> dict[str, str]:
    """Resolve registry UUIDs, preserving missing sources for diagnostics."""
    registry = er.async_get(hass)
    return {
        key: er.async_resolve_entity_id(registry, data[key]) or data[key]
        for key in SOURCE_FIELDS
        if data.get(key)
    }


def source_identity(
    hass: HomeAssistant, reference: str, entity_id: str
) -> SourceIdentity:
    """Check UUID ownership before reading; never follow an old name fallback."""
    registry = er.async_get(hass)
    registered = registry.async_get(entity_id)
    if not valid_entity_id(reference):
        return (
            SourceIdentity.REGISTRY_VERIFIED
            if registered is not None and registered.id == reference
            else SourceIdentity.REGISTRY_MISSING
        )
    # A name-only source cannot acquire an identity implicitly on registration.
    return (
        SourceIdentity.ENTITY_ID_ONLY
        if registered is None
        else SourceIdentity.REGISTRY_UNEXPECTED
    )


def capabilities(state: State | None) -> dict[str, Any]:
    """Expose only explicitly reported capabilities, never infer actuation."""
    if state is None or state.state in ("unknown", "unavailable"):
        return {"available": False}
    attrs = state.attributes
    features = attrs.get("supported_features")
    features_state = (
        "unknown"
        if features is None
        else "declared"
        if isinstance(features, int)
        and not isinstance(features, bool)
        and features >= 0
        else "invalid"
    )
    valid_features = features_state == "declared"
    mask = features if valid_features else 0
    modes = attrs.get("hvac_modes")
    modes_state = (
        "unknown"
        if modes is None
        else "declared"
        if isinstance(modes, (list, tuple))
        and all(isinstance(mode, str) and mode in HVAC_MODES for mode in modes)
        else "invalid"
    )
    modes = (
        sorted({mode for mode in modes if isinstance(mode, str) and mode in HVAC_MODES})
        if isinstance(modes, (list, tuple))
        else []
    )
    return {
        "available": True,
        "features_state": features_state,
        "modes_state": modes_state,
        "hvac_modes": modes,
        "target_temperature": bool(mask & ClimateEntityFeature.TARGET_TEMPERATURE)
        if valid_features
        else None,
        "target_temperature_range": bool(
            mask & ClimateEntityFeature.TARGET_TEMPERATURE_RANGE
        )
        if valid_features
        else None,
        "fan_mode": bool(mask & ClimateEntityFeature.FAN_MODE)
        if valid_features
        else None,
        "swing_mode": bool(mask & ClimateEntityFeature.SWING_MODE)
        if valid_features
        else None,
        "swing_horizontal_mode": bool(mask & ClimateEntityFeature.SWING_HORIZONTAL_MODE)
        if valid_features
        else None,
        "preset_mode": bool(mask & ClimateEntityFeature.PRESET_MODE)
        if valid_features
        else None,
        "min_temperature_c": normalize(
            attrs.get("min_temp"), "setpoint", attrs.get("temperature_unit")
        ),
        "max_temperature_c": normalize(
            attrs.get("max_temp"), "setpoint", attrs.get("temperature_unit")
        ),
        "temperature_unit": attrs.get("temperature_unit")
        if attrs.get("temperature_unit") in ("°C", "°F", "K")
        else None,
    }


def validate_sources(hass: HomeAssistant, data: Mapping[str, Any]) -> dict[str, str]:
    """Validate existence, domain, units and present values without I/O."""
    sources = resolve_sources(hass, data)
    errors: dict[str, str] = {}
    if CONF_MAX_AGE in data:
        max_age = finite_number(data[CONF_MAX_AGE])
        if max_age is None or not 60 <= max_age <= 86400:
            errors[CONF_MAX_AGE] = "invalid_age"
    seen: set[str] = set()
    registry = er.async_get(hass)
    for key, entity_id in sources.items():
        state = hass.states.get(entity_id)
        registered = registry.async_get(entity_id)
        if registered and registered.platform == DOMAIN:
            errors[key] = "self_reference"
            continue
        if entity_id in seen:
            errors[key] = "duplicate_source"
        seen.add(entity_id)
        if state is None:
            errors[key] = "entity_missing"
            continue
        if state.state in ("unavailable", "unknown"):
            errors[key] = "entity_unavailable"
            continue
        if key == CONF_CLIMATE:
            caps = capabilities(state)
            if state.domain != "climate":
                errors[key] = "invalid_domain"
            elif (
                caps["features_state"] == "invalid" or caps["modes_state"] == "invalid"
            ):
                errors[key] = "invalid_capabilities"
            elif not caps["hvac_modes"] or not (
                caps["target_temperature"] or caps["target_temperature_range"]
            ):
                errors[key] = "unsupported_climate"
            elif caps["temperature_unit"] is None:
                errors[key] = "invalid_unit"
            continue
        domains = ("sensor",)
        kind = {
            CONF_ROOM: "room",
            CONF_POWER: "power",
            CONF_OUTDOOR: "outdoor",
            CONF_REFERENCE: "reference",
        }[key]
        if key == CONF_REFERENCE:
            domains = ("sensor", "number", "input_number", "climate")
        if state.domain not in domains:
            errors[key] = "invalid_domain"
            continue
        climate_reference = state.domain == "climate"
        unit = state.attributes.get(
            "temperature_unit" if climate_reference else "unit_of_measurement"
        )
        valid_units = ("W", "kW") if kind == "power" else ("°C", "°F", "K")
        if unit not in valid_units:
            errors[key] = "invalid_unit"
            continue
        expected_class = "power" if kind == "power" else "temperature"
        if (
            state.domain == "sensor"
            and state.attributes.get("device_class") != expected_class
        ):
            errors[key] = "invalid_device_class"
            continue
        value = (
            state.attributes.get("temperature") if climate_reference else state.state
        )
        if normalize(value, kind, unit) is None:
            errors[key] = "invalid_value"
    return errors


def stable_sources(hass: HomeAssistant, data: Mapping[str, Any]) -> dict[str, Any]:
    """Store registry UUIDs where available, to survive entity renames."""
    result = dict(data)
    registry = er.async_get(hass)
    for key, entity_id in resolve_sources(hass, data).items():
        registered = registry.async_get(entity_id)
        result[key] = registered.id if registered else entity_id
    return result
