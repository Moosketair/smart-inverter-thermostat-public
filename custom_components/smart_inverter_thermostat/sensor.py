"""Read-only diagnostic sensors; no climate or other actuator platforms."""

from typing import Any

from homeassistant.components.sensor import (
    SensorDeviceClass,
    SensorEntity,
    SensorEntityDescription,
)
from homeassistant.const import EntityCategory
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.device_registry import DeviceEntryType, DeviceInfo
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.update_coordinator import CoordinatorEntity

from .airflow import AIRFLOW_ROLES, MODE_OPTIONS
from .const import DOMAIN
from .coordinator import ObservationCoordinator, SITConfigEntry
from .ha_adapter import discovered_airflow
from .source_trust import source_view

DESCRIPTIONS = (
    SensorEntityDescription(
        key="source_health",
        translation_key="source_health",
        device_class=SensorDeviceClass.ENUM,
        options=["ok", "degraded", "subscription_error"],
    ),
    SensorEntityDescription(key="state", translation_key="observed_mode"),
    SensorEntityDescription(key="hvac_action", translation_key="observed_action"),
    *(SensorEntityDescription(key=key, translation_key=key) for key in MODE_OPTIONS),
    *(
        SensorEntityDescription(
            key=key,
            translation_key=key,
            device_class=SensorDeviceClass.TEMPERATURE,
            native_unit_of_measurement="°C",
        )
        for key in (
            "room",
            "setpoint",
            "target_low",
            "target_high",
            "internal",
            "outdoor",
            "reference",
        )
    ),
    SensorEntityDescription(
        key="group_power",
        translation_key="group_power",
        device_class=SensorDeviceClass.POWER,
        native_unit_of_measurement="W",
    ),
)


async def async_setup_entry(
    hass: HomeAssistant, entry: SITConfigEntry, async_add_entities: AddEntitiesCallback
) -> None:
    """Expose the configured observation views."""
    coordinator = entry.runtime_data
    registry = er.async_get(hass)
    retired = {
        f"{entry.entry_id}_{role}"
        for role in ("group_power", "outdoor", "reference")
        if role not in coordinator.data
    }
    for registered in er.async_entries_for_config_entry(registry, entry.entry_id):
        if (
            registered.platform == DOMAIN
            and registered.domain == "sensor"
            and registered.unique_id in retired
        ):
            registry.async_remove(registered.entity_id)
    added = set()
    existing = {
        item.unique_id
        for item in er.async_entries_for_config_entry(registry, entry.entry_id)
        if item.platform == DOMAIN and item.domain == "sensor"
    }

    @callback
    def add_available() -> None:
        entities = []
        discovered = set(discovered_airflow(coordinator.data))
        for description in DESCRIPTIONS:
            key = description.key
            if key in added or (key != "source_health" and key not in coordinator.data):
                continue
            if (
                key in MODE_OPTIONS
                and f"{entry.entry_id}_{key}" not in existing
                and key not in discovered
            ):
                continue
            if (
                key
                in ("target_low", "target_high", "hvac_action", "setpoint", "internal")
                and f"{entry.entry_id}_{key}" not in existing
                and coordinator.data[key].value is None
            ):
                feature = {
                    "setpoint": "target_temperature",
                    "target_low": "target_temperature_range",
                    "target_high": "target_temperature_range",
                }.get(key)
                if not coordinator.capabilities.get(feature):
                    continue
            entities.append(ObservationSensor(coordinator, description))
            added.add(key)
        if entities:
            async_add_entities(entities)

    add_available()
    entry.async_on_unload(coordinator.async_add_listener(add_available))


class ObservationSensor(CoordinatorEntity[ObservationCoordinator], SensorEntity):
    """A cached state view with explicit quality and provenance."""

    _attr_has_entity_name = True
    _attr_entity_category = EntityCategory.DIAGNOSTIC

    def __init__(
        self, coordinator: ObservationCoordinator, description: SensorEntityDescription
    ) -> None:
        """Use entry-based stable identifiers, independent of source renames."""
        super().__init__(coordinator)
        self.entity_description = description
        self._attr_unique_id = f"{coordinator.entry.entry_id}_{description.key}"
        self._attr_device_info = DeviceInfo(
            identifiers={(DOMAIN, coordinator.entry.entry_id)},
            entry_type=DeviceEntryType.SERVICE,
            name=coordinator.entry.title,
        )
        # No mirrored statistics: these are diagnostic views, not new meters.
        self._attr_translation_key = description.translation_key
        self._last_publication = self._publication()

    def _publication(self) -> object:
        """Compare semantic state only; ignore changing evaluation time/age."""
        if self.entity_description.key == "source_health":
            return (self.native_value, self.extra_state_attributes)
        role = self.entity_description.key
        return (
            self.coordinator.data[role],
            self.coordinator.report_evidence(role, self.coordinator.data[role]),
            self.coordinator.last_update_success,
            self.coordinator.data[MODE_OPTIONS[role]] if role in MODE_OPTIONS else None,
        )

    @callback
    def _handle_coordinator_update(self) -> None:
        """Write only this entity's changed report/value/quality/provenance."""
        publication = self._publication()
        if publication != self._last_publication:
            self._last_publication = publication
            self.async_write_ha_state()

    @property
    def available(self) -> bool:
        """Expose qualified readings or current declared settings, separately."""
        if self.entity_description.key == "source_health":
            return True
        return super().available and self._view.value is not None

    @property
    def _view(self):
        role = self.entity_description.key
        return source_view(role, self.coordinator.data[role])

    @property
    def native_value(self) -> float | str | None:
        """Return a contextual display value, never synthesize a zero."""
        if self.entity_description.key == "source_health":
            return self.coordinator.health_status
        return self._view.value

    @property
    def capability_attributes(self) -> dict[str, Any] | None:
        """HA publishes capabilities even when the selected mode is unavailable."""
        if options_role := MODE_OPTIONS.get(self.entity_description.key):
            options = self.coordinator.data[options_role]
            health = options.health()
            # HA persists capability attributes in its registry. Do not write
            # it just because an unchanged declaration was reconfirmed.
            health.pop("reported_at")
            return {
                "semantics": "ha_declared_setting_not_physical_feedback",
                "declared_modes": list(options.value)
                if options.value is not None
                else None,
                "declared_modes_health": health,
            }
        return super().capability_attributes

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        """Explain quality without copying arbitrary source attributes."""
        if self.entity_description.key == "source_health":
            return {
                "sources": {
                    key: {
                        name: value
                        for name, value in sample.health().items()
                        if name != "reported_at"
                    }
                    | {"reading_status": source_view(key, sample).status.value}
                    for key, sample in self.coordinator.data.items()
                    if key not in self.coordinator.heaters and key not in AIRFLOW_ROLES
                },
                "subscription_error": self.coordinator.subscription_error,
                "observer_update_success": self.coordinator.last_update_success,
                "source_max_age_seconds": {
                    key: age
                    for key, age in self.coordinator.max_ages.items()
                    if key not in self.coordinator.heaters
                },
            }
        role = self.entity_description.key
        sample = self.coordinator.data[role]
        return {
            **sample.health(),
            "reading_status": self._view.status.value,
            "report_evidence": self.coordinator.report_evidence(role, sample),
            "scope": "outdoor_group"
            if self.entity_description.key == "group_power"
            else "observation",
        }
