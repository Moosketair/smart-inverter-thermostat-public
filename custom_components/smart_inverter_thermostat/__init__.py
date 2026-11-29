"""Smart Inverter Thermostat: passive observation only."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from homeassistant.core import HomeAssistant

    from .coordinator import SITConfigEntry


async def async_migrate_entry(hass: HomeAssistant, entry: SITConfigEntry) -> None:
    """Move the alpha.1 policy, without touching source references or storage."""
    from .const import CONF_MAX_AGE, CONF_SOURCE_MAX_AGES, DEFAULT_MAX_AGE
    from .observation import source_max_ages

    if entry.version != 1 or entry.minor_version != 1:
        return
    data = dict(entry.data)
    data.setdefault(CONF_MAX_AGE, DEFAULT_MAX_AGE)
    ages = source_max_ages(data, entry.options)
    data.pop(CONF_MAX_AGE)
    hass.config_entries.async_update_entry(
        entry,
        data=data,
        options={**entry.options, CONF_SOURCE_MAX_AGES: ages},
        minor_version=2,
    )


async def async_setup_entry(hass: HomeAssistant, entry: SITConfigEntry) -> None:
    """Read HA's state machine, never communicate with source devices."""
    from homeassistant.const import Platform

    from .const import CONF_POWER
    from .coordinator import ObservationCoordinator
    from .ha_adapter import stable_sources

    # The legacy startup pin already used for acquisition must survive unload
    # and rename for other entries' exclusive meter reservations.
    meter = stable_sources(hass, {CONF_POWER: entry.data.get(CONF_POWER)}).get(
        CONF_POWER
    )
    if meter and meter != entry.data[CONF_POWER]:
        hass.config_entries.async_update_entry(
            entry, data={**entry.data, CONF_POWER: meter}
        )
    coordinator = ObservationCoordinator(hass, entry)
    entry.runtime_data = coordinator
    entry.async_on_unload(coordinator.async_stop)
    if entry.options.get("history_enabled") is True:
        from .history_runtime import HistoryRuntime
        from .recorder_import import RecorderImport

        coordinator.history = HistoryRuntime(coordinator)
        entry.async_on_unload(coordinator.history.close)
        await coordinator.history.start()
        coordinator.history.importer = RecorderImport(coordinator.history)
    coordinator.async_start()
    await hass.config_entries.async_forward_entry_setups(entry, (Platform.SENSOR,))
    entry.async_on_unload(entry.add_update_listener(coordinator.async_entry_updated))
    if coordinator.history:
        from .history_api import register_view

        register_view(hass)


async def async_unload_entry(hass: HomeAssistant, entry: SITConfigEntry) -> None:
    """Unload sensors; HA then runs the registered cleanup callbacks."""
    from homeassistant.const import Platform

    await hass.config_entries.async_unload_platforms_or_raise(entry, (Platform.SENSOR,))
    coordinator = entry.runtime_data
    coordinator.async_stop()
    if coordinator.history:
        await coordinator.history.close()
