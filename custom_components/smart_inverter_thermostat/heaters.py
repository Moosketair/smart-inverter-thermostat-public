"""Bounded supplementary heater configuration; no HA or device dependencies."""

from dataclasses import dataclass

CONF_HEATERS = "heaters"
MAX_HEATERS = 3
HEATER_QUEUE_LIMIT = 128
HEATER_DOMAINS = {
    "heater_temperature": ["sensor"],
    "heater_power": ["sensor"],
    "heater_state": ["binary_sensor", "switch", "input_boolean", "sensor"],
    "heater_mode": ["climate", "select", "input_select"],
    "heater_activity": ["climate", "sensor"],
}
HEATER_FIELDS = {
    f"{role}_{slot}": role
    for slot in range(1, MAX_HEATERS + 1)
    for role in HEATER_DOMAINS
}
HEATER_TEXT = {"heater_mode", "heater_activity", "heater_state"}


@dataclass(frozen=True, slots=True)
class HeaterBinding:
    heater_id: str
    reference: str
    age: float


def heater_bindings(options):
    """Slots bound runtime cardinality; only immutable IDs identify equipment."""
    result = {}
    heaters = options.get(CONF_HEATERS, {})
    if len(heaters) > MAX_HEATERS:
        raise ValueError("heater_limit")
    for slot, (identifier, heater) in enumerate(heaters.items(), 1):
        for role, observation in heater["observations"].items():
            field = f"{role}_{slot}"
            if field not in HEATER_FIELDS:
                raise ValueError("invalid_heater_field")
            result[field] = HeaterBinding(identifier, *observation)
    return result
