"""Read and validate selected HA states; no device API or service access."""

from collections.abc import Mapping
from dataclasses import replace
from datetime import datetime
from typing import Any

from homeassistant.components.climate import ClimateEntityFeature
from homeassistant.const import EntityStateAttribute
from homeassistant.core import HomeAssistant, State, valid_entity_id
from homeassistant.helpers import entity_registry as er

from .airflow import AIRFLOW_ROLES, MAX_OPTIONS, MODE_OPTIONS, mode_options, valid_mode
from .const import (
    CONF_CLIMATE,
    CONF_OUTDOOR,
    CONF_POWER,
    CONF_REFERENCE,
    CONF_ROOM,
    DOMAIN,
    SOURCE_FIELDS,
)
from .heaters import HEATER_DOMAINS, HEATER_FIELDS, HEATER_TEXT
from .observation import Sample, SourceIdentity, make_sample, normalize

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

ROLE_ATTRIBUTES = {
    "hvac_action": "hvac_action",
    "setpoint": "temperature",
    "target_low": "target_temp_low",
    "target_high": "target_temp_high",
    "internal": "current_temperature",
}

_SETTING_FEATURES = {
    "fan_modes": ClimateEntityFeature.FAN_MODE,
    "swing_modes": ClimateEntityFeature.SWING_MODE,
    "swing_horizontal_modes": ClimateEntityFeature.SWING_HORIZONTAL_MODE,
}


def delivery_attributes(field, domain):
    """Allowlist inputs used by the configured field, not provider attributes."""
    common = {"assumed_state", "restored"}
    if field == CONF_CLIMATE:
        return common | {
            "temperature_unit",
            "supported_features",
            *ROLE_ATTRIBUTES.values(),
            *AIRFLOW_ROLES,
        }
    common.add("temperature_unit" if domain == "climate" else "unit_of_measurement")
    if domain in ("sensor", "binary_sensor"):
        common.add("device_class")
    if field == CONF_REFERENCE and domain == "climate":
        common.add("temperature")
    if HEATER_FIELDS.get(field) == "heater_mode" and domain in (
        "select",
        "input_select",
    ):
        common.add("options")
    if HEATER_FIELDS.get(field) == "heater_activity" and domain == "climate":
        common.add("hvac_action")
    return common


def role_value(state: State, role: str) -> object:
    """Read only the payload relevant to this role, not heartbeat attributes."""
    attribute = role if role in AIRFLOW_ROLES else ROLE_ATTRIBUTES.get(role)
    if HEATER_FIELDS.get(role) == "heater_activity" and state.entity_id.startswith(
        "climate."
    ):
        attribute = "hvac_action"
    if role == "reference" and state.entity_id.startswith("climate."):
        attribute = "temperature"
    return state.attributes.get(attribute) if attribute else state.state


def is_restored(state: State) -> bool:
    return state.attributes.get(EntityStateAttribute.RESTORED) is True


def measurement_unit(state: State) -> str | None:
    unit = state.attributes.get(
        "temperature_unit"
        if state.entity_id.startswith("climate.")
        else "unit_of_measurement"
    )
    return unit if unit in ("°C", "°F", "K", "W", "kW") else None


def _airflow_samples(state, identity, now, max_age):
    """Separately qualify each selection and the corresponding capability."""
    if state is not None and not state.entity_id.startswith("climate."):
        state = None
    available = state is not None and state.state not in ("unknown", "unavailable")
    restored = state is not None and is_restored(state)
    attributes = state.attributes if available and not restored else {}
    mask = attributes.get("supported_features")
    valid_mask = isinstance(mask, int) and not isinstance(mask, bool) and mask >= 0
    for role in AIRFLOW_ROLES:
        feature = _SETTING_FEATURES.get(role)
        raw = attributes.get(role)
        value = mode_options(raw) if feature else raw if valid_mode(raw) else None
        support = None
        if feature and available:
            support = (
                ("supported" if mask & feature else "unsupported")
                if valid_mask
                else ("unknown" if mask is None else "invalid")
            )
        sample = make_sample(
            # The shared state normalizer supplies freshness and quality. Only
            # the separately validated immutable list may replace its text.
            "declared" if isinstance(value, tuple) else value,
            kind="state",
            unit=None,
            reported_at=None,
            now=now,
            max_age=max_age,
            state=state.state if state else None,
            metadata_valid=raw is None or value is not None,
            assumed_state=attributes.get("assumed_state"),
            source_identity=identity,
            restored=restored,
        )
        yield (
            role,
            replace(
                sample,
                value=value if sample.value is not None else None,
                setting_support=support,
                attribute_status=(
                    "attribute_null" if role in attributes else "attribute_absent"
                )
                if available and not restored and raw is None
                else None,
            ),
        )


def discovered_airflow(samples):
    """Once discovered, both roles of an axis matter, even if one is missing."""
    for mode, options in MODE_OPTIONS.items():
        setting, capability = samples[mode], samples[options]
        if not setting.restored and (
            setting.value is not None
            or bool(capability.value)
            or capability.setting_support == "supported"
        ):
            yield mode
            yield options


def sample_source(
    state: State | None,
    field: str,
    identity: SourceIdentity,
    now: datetime,
    max_age: float,
    report: datetime | None = None,
    *,
    airflow: bool = False,
) -> dict[str, Sample]:
    """Normalize cached/event/Recorder states through the same quality gate."""
    result = {}
    # Recorder LazyState deliberately does not initialize State.domain.
    domain = state.entity_id.partition(".")[0] if state else None
    supplementary = HEATER_FIELDS.get(field)
    for role, key in ((field, field),) if supplementary else ROLE_FIELDS.items():
        if key != field:
            continue
        kind = {
            "hvac_action": "state",
            "target_low": "setpoint",
            "target_high": "setpoint",
            "group_power": "power",
        }.get(role, role)
        if supplementary:
            kind = (
                "state"
                if supplementary in HEATER_TEXT
                else "heater_power"
                if supplementary == "heater_power"
                else supplementary
            )
        value = None
        unit = None
        valid = True
        if state is not None:
            value = role_value(state, role)
            unit = measurement_unit(state)
            if supplementary and domain not in HEATER_DOMAINS[supplementary]:
                valid = False
            if supplementary == "heater_state" and domain == "binary_sensor":
                valid = state.attributes.get("device_class") in (
                    None,
                    "heat",
                    "running",
                    "power",
                )
            if domain == "sensor" and state.attributes.get("device_class") != (
                "enum"
                if supplementary in HEATER_TEXT
                else "power"
                if kind in ("power", "heater_power")
                else "temperature"
            ):
                valid = False
            if domain in ("select", "input_select") and supplementary == "heater_mode":
                options = state.attributes.get("options")
                valid = (
                    isinstance(options, (tuple, list))
                    and 1 <= len(options) <= len(HVAC_MODES)
                    and value in options
                    and all(
                        isinstance(item, str) and item in HVAC_MODES for item in options
                    )
                )
            if (
                kind == "state"
                and value is not None
                and (
                    not isinstance(value, str)
                    or value
                    not in (
                        ("on", "off")
                        if supplementary == "heater_state"
                        else HVAC_ACTIONS
                        if role == "hvac_action" or supplementary == "heater_activity"
                        else HVAC_MODES
                    )
                )
            ):
                valid = False
                value = None
        result[role] = make_sample(
            value,
            kind=kind,
            unit=unit,
            reported_at=report,
            now=now,
            max_age=max_age,
            state=state.state if state else None,
            metadata_valid=valid,
            assumed_state=state.attributes.get("assumed_state") if state else None,
            source_identity=identity,
            restored=state is not None and is_restored(state),
            supplementary=bool(supplementary),
        )
        if (
            role in ("target_low", "target_high", "hvac_action")
            and state is not None
            and state.state not in ("unknown", "unavailable", "")
            and state.attributes.get(ROLE_ATTRIBUTES[role]) is None
        ):
            mask = state.attributes.get("supported_features")
            unsupported = (
                role != "hvac_action"
                and isinstance(mask, int)
                and not isinstance(mask, bool)
                and mask >= 0
                and not mask & ClimateEntityFeature.TARGET_TEMPERATURE_RANGE
            )
            result[role] = replace(
                result[role],
                attribute_status=(
                    "unsupported"
                    if unsupported
                    else "attribute_null"
                    if ROLE_ATTRIBUTES[role] in state.attributes
                    else "attribute_absent"
                ),
            )
    if airflow and field == CONF_CLIMATE:
        result.update(_airflow_samples(state, identity, now, max_age))
    return result


def resolve_sources(hass: HomeAssistant, data: Mapping[str, Any]) -> dict[str, str]:
    """Resolve registry UUIDs, preserving missing sources for diagnostics."""
    registry = er.async_get(hass)
    return {
        key: er.async_resolve_entity_id(registry, data[key]) or data[key]
        for key in (*SOURCE_FIELDS, *(k for k in data if k in HEATER_FIELDS))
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
    bounded_modes = isinstance(modes, (list, tuple)) and len(modes) <= MAX_OPTIONS
    modes_state = (
        "unknown"
        if modes is None
        else "declared"
        if bounded_modes
        and all(isinstance(mode, str) and mode in HVAC_MODES for mode in modes)
        else "invalid"
    )
    modes = (
        sorted({mode for mode in modes if isinstance(mode, str) and mode in HVAC_MODES})
        if bounded_modes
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
