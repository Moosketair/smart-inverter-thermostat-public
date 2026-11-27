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

from .const import DOMAIN
from .coordinator import ObservationCoordinator, SITConfigEntry

DESCRIPTIONS = (
    SensorEntityDescription(
        key="source_health",
        translation_key="source_health",
        device_class=SensorDeviceClass.ENUM,
        options=["ok", "degraded", "subscription_error"],
    ),
    SensorEntityDescription(key="state", translation_key="observed_mode"),
    SensorEntityDescription(key="hvac_action", translation_key="observed_action"),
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
    async_add_entities(
        [
            ObservationSensor(coordinator, description)
            for description in DESCRIPTIONS
            if description.key == "source_health" or description.key in coordinator.data
        ]
    )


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
        return (
            self.coordinator.data[self.entity_description.key],
            self.coordinator.last_update_success,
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
        """Stale/invalid/missing values are never exposed as current readings."""
        if self.entity_description.key == "source_health":
            return True
        return (
            super().available
            and self.coordinator.data[self.entity_description.key].usable
        )

    @property
    def native_value(self) -> float | str | None:
        """Return only usable observations, never synthesize a zero."""
        if self.entity_description.key == "source_health":
            return self.coordinator.health_status
        sample = self.coordinator.data[self.entity_description.key]
        return sample.value if sample.usable else None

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
                    for key, sample in self.coordinator.data.items()
                },
                "subscription_error": self.coordinator.subscription_error,
                "observer_update_success": self.coordinator.last_update_success,
                "max_age_seconds": self.coordinator.max_age,
            }
        sample = self.coordinator.data[self.entity_description.key]
        return {
            **sample.health(),
            "scope": "outdoor_group"
            if self.entity_description.key == "group_power"
            else "observation",
        }
