"""Constants for passive observation."""

DOMAIN = "smart_inverter_thermostat"
CONF_CLIMATE = "climate_entity"
CONF_ROOM = "room_temperature_entity"
CONF_POWER = "group_power_entity"
CONF_OUTDOOR = "outdoor_temperature_entity"
CONF_REFERENCE = "reference_entity"
CONF_MAX_AGE = "max_age_seconds"
DEFAULT_MAX_AGE = 900
SOURCE_FIELDS = (CONF_CLIMATE, CONF_ROOM, CONF_POWER, CONF_OUTDOOR, CONF_REFERENCE)
