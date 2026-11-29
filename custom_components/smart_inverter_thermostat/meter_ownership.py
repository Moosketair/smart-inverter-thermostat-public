"""Resolve configured and still-live meter claims on the HA event loop."""

from homeassistant.core import valid_entity_id
from homeassistant.helpers import entity_registry as er

from .const import CONF_POWER, DOMAIN
from .heaters import CONF_HEATERS


def meter_key(registry, reference):
    """UUID wherever known; an unresolved UUID never falls back to a name."""
    if valid_entity_id(reference) and (registered := registry.async_get(reference)):
        return registered.id
    return reference


def _claims(hass):
    registry = er.async_get(hass)
    for entry in hass.config_entries.async_entries(DOMAIN):
        primary = (entry.entry_id, None)
        if reference := entry.data.get(CONF_POWER):
            yield primary, meter_key(registry, reference)
        for heater_id, heater in entry.options.get(CONF_HEATERS, {}).items():
            if power := heater["observations"].get("heater_power"):
                yield (entry.entry_id, heater_id), meter_key(registry, power[0])
        # An accepted edit may not yet have unloaded its old subscriptions.
        try:
            runtime = entry.runtime_data
        except AttributeError:
            continue
        if runtime.active:
            for field, reference in runtime.meter_references.items():
                yield runtime.meter_owner(field), meter_key(registry, reference)


def meter_conflicts(hass, meters, *, configuring=False):
    """A group takes priority over a heater; peer claims have no implicit winner."""
    if not meters:
        return set()
    registry = er.async_get(hass)
    keys = {
        field: (owner, meter_key(registry, ref))
        for field, (owner, ref) in meters.items()
    }
    return {
        field
        for other, key in _claims(hass)
        for field, (owner, selected) in keys.items()
        if selected == key
        and owner != other
        and (configuring or owner[1] is not None or other[1] is None)
    }
