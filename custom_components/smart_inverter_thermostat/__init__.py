"""Smart Inverter Thermostat: passive observation only."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from homeassistant.core import HomeAssistant

    from .coordinator import SITConfigEntry


async def async_setup_entry(hass: HomeAssistant, entry: SITConfigEntry) -> None:
    """Read HA's state machine, never communicate with source devices."""
    from homeassistant.const import Platform

    from .coordinator import ObservationCoordinator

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
