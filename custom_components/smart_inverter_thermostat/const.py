"""Constants for passive observation."""

DOMAIN = "smart_inverter_thermostat"
CONF_CLIMATE = "climate_entity"
CONF_ROOM = "room_temperature_entity"
CONF_POWER = "group_power_entity"
CONF_OUTDOOR = "outdoor_temperature_entity"
CONF_REFERENCE = "reference_entity"
CONF_MAX_AGE = "max_age_seconds"
CONF_SOURCE_MAX_AGES = "source_max_age_seconds"
DEFAULT_MAX_AGE = 900
MIN_MAX_AGE = 60
MAX_MAX_AGE = 86400
SOURCE_FIELDS = (CONF_CLIMATE, CONF_ROOM, CONF_POWER, CONF_OUTDOOR, CONF_REFERENCE)
SOURCE_MAX_AGE_DEFAULTS = {
    CONF_CLIMATE: 120,
    CONF_ROOM: 3600,
    CONF_POWER: 60,
    CONF_OUTDOOR: 3600,
    CONF_REFERENCE: 3600,
}
