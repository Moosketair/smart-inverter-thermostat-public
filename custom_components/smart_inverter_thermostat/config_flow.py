"""Native configuration and reconfiguration of a passive observer."""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

import probatio
from homeassistant.config_entries import (
    ConfigFlow,
    ConfigFlowResult,
    OptionsFlow,
)
from homeassistant.const import ATTR_FRIENDLY_NAME
from homeassistant.core import callback, valid_entity_id
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers import selector
from homeassistant.util import dt as dt_util

from .airflow import AIRFLOW_ROLES
from .const import (
    CONF_CLIMATE,
    CONF_OUTDOOR,
    CONF_POWER,
    CONF_REFERENCE,
    CONF_ROOM,
    CONF_SOURCE_MAX_AGES,
    DOMAIN,
    MAX_MAX_AGE,
    MIN_MAX_AGE,
    SOURCE_FIELDS,
)
from .ha_adapter import resolve_sources, sample_source, stable_sources, validate_sources
from .heaters import CONF_HEATERS, HEATER_DOMAINS, MAX_HEATERS, heater_bindings
from .history import ROLES
from .history_export import KINDS, PRESET_HOURS, ExportPeriodError, export_period
from .meter_ownership import meter_conflicts
from .observation import SourceIdentity, source_max_ages, valid_max_age
from .options_summary import async_summary_text, import_summary, storage_summary

INSTANCE_NAME = "instance_name"
MAX_INSTANCE_NAME = 100
REMOVE_MISSING_OPTIONAL = "remove_missing_optional_sources"
CONFIRM_SOURCE_CHANGES = "confirm_source_changes"
OPTIONAL_SOURCES = (CONF_POWER, CONF_OUTDOOR, CONF_REFERENCE)


@dataclass(frozen=True, slots=True)
class ReconfigureDraft:
    submitted: dict[str, Any]
    sources: dict[str, str]
    references: dict[str, str]


def reserved_heater_entities(hass, entry, exclude=None):
    fields = {
        key: binding.reference
        for key, binding in heater_bindings(entry.options).items()
        if binding.heater_id != exclude
    }
    return set(resolve_sources(hass, fields).values())


def _default_instance_name(hass, climate_id):
    state = hass.states.get(climate_id)
    registered = er.async_get(hass).async_get(climate_id)
    candidates = (
        registered.name if registered else None,
        state.attributes.get(ATTR_FRIENDLY_NAME) if state else None,
        registered.original_name if registered else None,
        climate_id.partition(".")[2].replace("_", " "),
    )
    return next(
        (name.strip() for name in candidates if isinstance(name, str) and name.strip()),
        climate_id,
    )


def configuration_schema(
    defaults: dict[str, Any], *, new_entry: bool, missing_optional: bool = False
) -> probatio.Schema:
    """Use entity selectors; validation remains server-side."""
    fields = {}
    for key, domains, required in (
        (CONF_CLIMATE, ["climate"], True),
        (CONF_ROOM, ["sensor"], True),
        (CONF_POWER, ["sensor"], False),
        (CONF_OUTDOOR, ["sensor"], False),
        (CONF_REFERENCE, ["sensor", "number", "input_number", "climate"], False),
    ):
        marker = probatio.Required if required else probatio.Optional
        kwargs = (
            {"description": {"suggested_value": defaults[key]}}
            if key in defaults
            else {}
        )
        fields[marker(key, **kwargs)] = selector.EntitySelector(
            selector.EntitySelectorConfig(domain=domains)
        )
    if new_entry:
        fields[
            probatio.Optional(
                INSTANCE_NAME,
                description={"suggested_value": defaults.get(INSTANCE_NAME, "")},
            )
        ] = selector.TextSelector()
    elif missing_optional:
        fields[probatio.Optional(REMOVE_MISSING_OPTIONAL)] = bool
    return probatio.Schema(fields)


def freshness_schema(ages: dict[str, float]) -> probatio.Schema:
    """Show one age per selected source, even if it is currently unavailable."""
    return probatio.Schema(
        {
            probatio.Required(key, default=age): selector.NumberSelector(
                selector.NumberSelectorConfig(
                    min=MIN_MAX_AGE,
                    max=MAX_MAX_AGE,
                    step="any",
                    mode=selector.NumberSelectorMode.BOX,
                )
            )
            for key, age in ages.items()
        }
    )


class SITConfigFlow(ConfigFlow, domain=DOMAIN):
    """One observed split, one room probe and one physical meter per entry."""

    VERSION = 1
    MINOR_VERSION = 2
    _reconfigure_data: Mapping[str, Any]
    _initial_references: dict[str, str]
    _suggested_sources: dict[str, tuple[str, str]]
    _initial_source_choices: dict[str, tuple[str, str]]
    _optional_omissions_to_keep: dict[str, str]
    _pending_reconfigure: ReconfigureDraft | None = None

    @staticmethod
    @callback
    def async_get_options_flow(config_entry):
        return HistoryOptionsFlow()

    async def async_step_user(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Create a passive observer."""
        return await self._async_configure("user", user_input)

    async def async_step_reconfigure(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Replace selected sources, preserving topology/entity identifiers."""
        return await self._async_configure("reconfigure", user_input)

    async def async_step_confirm_reconfigure(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Accept a separate affirmative action on the displayed selection."""
        draft = self._pending_reconfigure
        assert draft is not None
        if user_input is None:
            assert self.cur_step is not None
            return self.cur_step
        if not user_input[CONFIRM_SOURCE_CHANGES]:
            return self.async_abort(reason="reconfigure_cancelled")
        return await self._async_configure("reconfigure", draft.submitted)

    async def _async_configure(
        self, step: str, user_input: dict[str, Any] | None
    ) -> ConfigFlowResult:
        """Validate all fields and reject cross-entry ownership conflicts."""
        entry = self._get_reconfigure_entry() if step == "reconfigure" else None
        if entry and user_input is None and self.cur_step is not None:
            # A GET for the current form must not replace the evidence bound
            # to the flow ID while a client can still submit the old form.
            return self.cur_step
        errors = {}
        defaults = user_input
        if user_input is not None:
            if entry and self._reconfigure_base_changed(entry):
                return self.async_abort(reason="reconfigure_stale")
            errors = validate_sources(self.hass, user_input)
            sources = resolve_sources(self.hass, user_input)
            data = stable_sources(self.hass, sources)
            if entry:
                if any(
                    sources.get(key) == name
                    and (
                        data.get(key) != reference
                        or errors.get(key) == "entity_missing"
                    )
                    for choices in (
                        self._initial_source_choices,
                        self._suggested_sources,
                    )
                    for key, (name, reference) in choices.items()
                ):
                    # Never return a form that drops the only witness for a
                    # selection already known to be missing or ambiguous.
                    return self.async_abort(reason="reconfigure_stale")
                if not user_input.get(REMOVE_MISSING_OPTIONAL):
                    registry = er.async_get(self.hass)
                    for key, reference in self._optional_omissions_to_keep.items():
                        if key in data:
                            continue
                        if reference in data.values():
                            errors[key] = "duplicate_source"
                        elif valid_entity_id(reference) and registry.async_get(
                            reference
                        ):
                            # Preserving an unpinned name must not adopt a new owner.
                            return self.async_abort(reason="reconfigure_stale")
                        data[key] = reference
                defaults = dict(data)
                if (draft := self._pending_reconfigure) is not None and (
                    sources != draft.sources or data != draft.references
                ):
                    return self.async_abort(reason="reconfigure_stale")
            name = user_input.get(INSTANCE_NAME, "").strip() if entry is None else ""
            if len(name) > MAX_INSTANCE_NAME:
                errors[INSTANCE_NAME] = "invalid_instance_name"
            for other in self._async_current_entries():
                reserved = reserved_heater_entities(self.hass, other)
                for key, entity in sources.items():
                    if entity in reserved:
                        errors[key] = "duplicate_source"
                if entry and other.entry_id == entry.entry_id:
                    continue
                existing = resolve_sources(self.hass, other.data)
                if sources.get(CONF_CLIMATE) == existing.get(CONF_CLIMATE):
                    errors[CONF_CLIMATE] = "already_configured"
                if sources.get(CONF_POWER) and sources[CONF_POWER] == existing.get(
                    CONF_POWER
                ):
                    errors[CONF_POWER] = "meter_in_use"
            if not errors:
                unique_id = data[CONF_CLIMATE]
                await self.async_set_unique_id(unique_id)
                if entry and self._reconfigure_base_changed(entry):
                    return self.async_abort(reason="reconfigure_stale")
                if data.get(CONF_POWER) and meter_conflicts(
                    self.hass,
                    {
                        CONF_POWER: (
                            (entry.entry_id if entry else None, None),
                            data[CONF_POWER],
                        )
                    },
                    configuring=True,
                ):
                    errors[CONF_POWER] = "meter_in_use"
                elif entry:
                    if self._pending_reconfigure is None:
                        replacements = {
                            key: name
                            for key, name in sources.items()
                            if data[key] != self._initial_references.get(key)
                        }
                        if replacements:
                            return self._show_source_confirmation(
                                user_input, sources, data, replacements
                            )
                    if entry.update_listeners:
                        return self.async_update_and_abort(
                            entry, unique_id=unique_id, data=data
                        )
                    return self.async_update_reload_and_abort(
                        entry,
                        unique_id=unique_id,
                        data=data,
                        reload_even_if_entry_is_unchanged=False,
                    )
                else:
                    self._abort_if_unique_id_configured()
                    title = name or _default_instance_name(
                        self.hass, sources[CONF_CLIMATE]
                    )
                    return self.async_create_entry(title=title, data=data)
        if entry:
            if self._pending_reconfigure is not None:
                return self.async_abort(reason="reconfigure_stale")
            configured = self._reconfigure_references(entry)
            defaults = self._reconfigure_suggestions(
                configured if defaults is None else defaults, errors
            )
            if self.cur_step is None:
                # Retain only the original and current form, not an unbounded
                # list of retries. Only a distinct confirmation can add a source.
                self._reconfigure_data = entry.data
                self._initial_references = configured
                self._initial_source_choices = self._suggested_sources.copy()
                self._optional_omissions_to_keep = {}
            registry = er.async_get(self.hass)
            for key in OPTIONAL_SOURCES:
                if (
                    key not in defaults
                    and (reference := configured.get(key))
                    and self._source_suggestion(registry, reference)[0] is None
                ):
                    # Keep the meaning of an omitted field for every form
                    # served under this flow ID, even after its UUID returns.
                    self._optional_omissions_to_keep[key] = reference
                    errors.setdefault(key, "entity_missing")
        return self.async_show_form(
            step_id=step,
            data_schema=configuration_schema(
                defaults or {},
                new_entry=entry is None,
                missing_optional=bool(entry and self._optional_omissions_to_keep),
            ),
            errors=errors,
        )

    def _reconfigure_base_changed(self, entry) -> bool:
        return (
            entry.data is not self._reconfigure_data
            or self._reconfigure_references(entry) != self._initial_references
        )

    def _show_source_confirmation(self, user_input, sources, data, replacements):
        self._pending_reconfigure = ReconfigureDraft(dict(user_input), sources, data)
        return self.async_show_form(
            step_id="confirm_reconfigure",
            # The HA BooleanSelector coerces strings such as "false" to True.
            data_schema=probatio.Schema(
                {probatio.Required(CONFIRM_SOURCE_CHANGES): bool}
            ),
            description_placeholders={
                key: replacements.get(key, "—") for key in SOURCE_FIELDS
            },
        )

    @staticmethod
    def _reconfigure_references(entry) -> dict[str, str]:
        """Keep a legacy name's existing pin rather than following its new owner."""
        references = {
            key: entry.data[key] for key in SOURCE_FIELDS if entry.data.get(key)
        }
        try:
            runtime = entry.runtime_data
        except AttributeError:
            return references
        return {
            key: runtime.configured_source_reference(key, reference)
            for key, reference in references.items()
        }

    def _source_suggestion(self, registry, reference) -> tuple[str | None, str]:
        if valid_entity_id(reference):
            if registry.async_get(reference):
                # No UUID was proved for this reference. Do not suggest the
                # current owner, including when redisplaying a stale submission.
                return None, "source_selection_changed"
            name = reference if self.hass.states.get(reference) else None
        else:
            name = er.async_resolve_entity_id(registry, reference)
        return name, "entity_missing"

    def _reconfigure_suggestions(self, data, errors) -> dict[str, str]:
        """Show current HA names, remembering the identity behind each suggestion."""
        registry = er.async_get(self.hass)
        self._suggested_sources = {}
        for key in SOURCE_FIELDS:
            if not (reference := data.get(key)):
                continue
            entity_id, error = self._source_suggestion(registry, reference)
            if entity_id is not None:
                self._suggested_sources[key] = (entity_id, reference)
            else:
                errors.setdefault(key, error)
        return {key: name for key, (name, _) in self._suggested_sources.items()}


class HistoryOptionsFlow(OptionsFlow):
    """Native admin-only settings, import/cancel, confirmed delete and export."""

    async def _admin_user(self):
        from homeassistant.helpers.http import current_request

        # HA 2026.11.1 options HTTP views pass an empty flow context.
        # Authenticate against the actual request, not a presumed user_id.
        request = current_request.get()
        if request is not None:
            user = request.get("hass_user")
        else:
            user_id = self.context.get("user_id")
            user = await self.hass.auth.async_get_user(user_id) if user_id else None
        return user if user is not None and user.is_admin else None

    async def _admin(self):
        return (await self._admin_user()) is not None

    def _coordinator(self):
        try:
            return self.config_entry.runtime_data
        except AttributeError:
            return None

    async def async_step_init(self, user_input=None):
        if not await self._admin():
            return self.async_abort(reason="admin_required")
        return self.async_show_menu(
            step_id="init",
            menu_options=[
                "general",
                "freshness",
                "heaters",
                "settings",
                "import_history",
                "export",
                "maintenance",
            ],
        )

    async def async_step_general(self, user_input=None):
        if not await self._admin():
            return self.async_abort(reason="admin_required")
        entry = self.config_entry
        errors = {}
        if user_input is not None:
            name = user_input[INSTANCE_NAME].strip()
            if name == entry.title:
                return self.async_create_entry(title="", data=dict(entry.options))
            if not name or len(name) > MAX_INSTANCE_NAME:
                errors[INSTANCE_NAME] = "invalid_instance_name"
            elif entry.title != self._original_title:
                return self.async_abort(reason="instance_name_changed")
            else:
                self.hass.config_entries.async_update_entry(entry, title=name)
                return self.async_create_entry(title="", data=dict(entry.options))
        else:
            self._original_title = entry.title
        return self.async_show_form(
            step_id="general",
            data_schema=probatio.Schema(
                {
                    probatio.Required(
                        INSTANCE_NAME, default=entry.title
                    ): selector.TextSelector()
                }
            ),
            errors=errors,
        )

    async def async_step_maintenance(self, user_input=None):
        if not await self._admin():
            return self.async_abort(reason="admin_required")
        coordinator = self._coordinator()
        options = ["delete_history"] if coordinator else []
        if coordinator and coordinator.history is not None:
            options.insert(0, "recover_history")
        if not options:
            return self.async_abort(reason="storage_not_loaded")
        return self.async_show_menu(step_id="maintenance", menu_options=options)

    async def async_step_heaters(self, user_input=None):
        if not await self._admin():
            return self.async_abort(reason="admin_required")
        self._heater_id = None
        heaters = self.config_entry.options.get(CONF_HEATERS, {})
        options = []
        if len(heaters) < MAX_HEATERS:
            options.append("add_heater")
        if heaters:
            options.extend(("edit_heater", "remove_heater"))
        return self.async_show_menu(step_id="heaters", menu_options=options)

    async def async_step_add_heater(self, user_input=None):
        self._heater_id = None
        return await self.async_step_heater(user_input)

    async def _choose_heater(self, step, user_input):
        if not await self._admin():
            return self.async_abort(reason="admin_required")
        heaters = self.config_entry.options.get(CONF_HEATERS, {})
        if user_input is None:
            return self.async_show_form(
                step_id=step,
                data_schema=probatio.Schema(
                    {
                        probatio.Required("source"): selector.SelectSelector(
                            selector.SelectSelectorConfig(
                                options=[
                                    {"value": key, "label": f"{i}. {heater['name']}"}
                                    for i, (key, heater) in enumerate(
                                        heaters.items(), 1
                                    )
                                ]
                            )
                        )
                    }
                ),
            )
        self._heater_id = user_input["source"]
        if self._heater_id not in heaters:
            return self.async_abort(reason="heater_changed")
        if step == "remove_heater":
            return self.async_create_entry(
                title="",
                data={
                    **self.config_entry.options,
                    CONF_HEATERS: {
                        k: v for k, v in heaters.items() if k != self._heater_id
                    },
                },
            )
        return await self.async_step_heater()

    async def async_step_edit_heater(self, user_input=None):
        return await self._choose_heater("edit_heater", user_input)

    async def async_step_remove_heater(self, user_input=None):
        return await self._choose_heater("remove_heater", user_input)

    async def async_step_heater(self, user_input=None):
        if not await self._admin():
            return self.async_abort(reason="admin_required")
        entry = self.config_entry
        heaters = entry.options.get(CONF_HEATERS, {})
        old = heaters.get(self._heater_id, {})
        if (self._heater_id and not old) or (not old and len(heaters) >= MAX_HEATERS):
            return self.async_abort(reason="heater_changed")
        observations = old.get("observations", {})
        current = resolve_sources(
            self.hass, {role + "_1": item[0] for role, item in observations.items()}
        )
        defaults = {
            "name": old.get("name", ""),
            "type": old.get("type", ""),
            **{role: current[role + "_1"] for role in observations},
        }
        errors = {}
        if user_input is not None:
            defaults.update(user_input)
            name = user_input.get("name", "").strip()
            kind = user_input.get("type", "").strip()
            if not name or max(len(name), len(kind)) > 64:
                errors["base"] = "heater_label"
            selected = {k: user_input[k] for k in HEATER_DOMAINS if user_input.get(k)}
            if not selected:
                errors["base"] = "heater_observation"
            if not errors:
                self._heater_draft = (name, kind, selected)
                return await self.async_step_heater_ages()
        fields = {
            probatio.Required(
                "name", default=defaults["name"]
            ): selector.TextSelector(),
            probatio.Optional(
                "type", description={"suggested_value": defaults["type"]}
            ): selector.TextSelector(),
        }
        for role, domains in HEATER_DOMAINS.items():
            kwargs = (
                {"description": {"suggested_value": defaults[role]}}
                if defaults.get(role)
                else {}
            )
            fields[probatio.Optional(role, **kwargs)] = selector.EntitySelector(
                selector.EntitySelectorConfig(domain=domains)
            )
        return self.async_show_form(
            step_id="heater", data_schema=probatio.Schema(fields), errors=errors
        )

    async def async_step_heater_ages(self, user_input=None):
        if not await self._admin():
            return self.async_abort(reason="admin_required")
        entry = self.config_entry
        heaters = entry.options.get(CONF_HEATERS, {})
        old = heaters.get(self._heater_id, {}).get("observations", {})
        name, kind, selected = self._heater_draft
        ages = {
            k: old[k][1] if k in old else 60 if k == "heater_power" else 3600
            for k in selected
        }
        errors = {}
        if user_input is not None:
            if (self._heater_id and self._heater_id not in heaters) or (
                self._heater_id is None and len(heaters) >= MAX_HEATERS
            ):
                return self.async_abort(reason="heater_changed")
            reserved = set()
            for other in self.hass.config_entries.async_entries(DOMAIN):
                reserved.update(resolve_sources(self.hass, other.data).values())
                reserved.update(
                    reserved_heater_entities(self.hass, other, self._heater_id)
                )
            refs = stable_sources(self.hass, {k + "_1": v for k, v in selected.items()})
            resolved = resolve_sources(self.hass, refs)
            observations = {}
            seen = {}
            for role in selected:
                field = role + "_1"
                entity = resolved[field]
                age = valid_max_age(user_input.get(role))
                if age is None:
                    errors[role] = "invalid_age"
                    continue
                if entity in reserved:
                    return self.async_abort(reason="heater_in_use")
                if entity in seen and (
                    not entity.startswith("climate.")
                    or {seen[entity], role} != {"heater_mode", "heater_activity"}
                ):
                    return self.async_abort(reason="heater_in_use")
                seen[entity] = role
                ref = refs[field]
                # An unmodified reference may be unavailable; never silently
                # replace a name-only selection by a newly registered UUID.
                if role in old and selected[role] == old[role][0]:
                    ref = old[role][0]
                if role not in old or ref != old[role][0]:
                    registered = er.async_get(self.hass).async_get(entity)
                    state = self.hass.states.get(entity)
                    sample = sample_source(
                        state, field, SourceIdentity.NOT_CHECKED, dt_util.utcnow(), age
                    )[field]
                    if (
                        registered and registered.platform == DOMAIN
                    ) or sample.value is None:
                        return self.async_abort(reason="heater_invalid_entity")
                observations[role] = [ref, age]
            if not errors:
                identifier = self._heater_id or uuid4().hex
                if "heater_power" in observations and meter_conflicts(
                    self.hass,
                    {
                        "heater_power": (
                            (entry.entry_id, identifier),
                            observations["heater_power"][0],
                        )
                    },
                    configuring=True,
                ):
                    return self.async_abort(reason="heater_in_use")
                return self.async_create_entry(
                    title="",
                    data={
                        **entry.options,
                        CONF_HEATERS: {
                            **heaters,
                            identifier: {
                                "name": name,
                                "type": kind,
                                "zone_id": entry.entry_id + "_zone",
                                "observations": observations,
                            },
                        },
                    },
                )
        return self.async_show_form(
            step_id="heater_ages", data_schema=freshness_schema(ages), errors=errors
        )

    async def async_step_freshness(self, user_input=None):
        """Apply the age policy without selecting sources again."""
        if not await self._admin():
            return self.async_abort(reason="admin_required")
        entry = self.config_entry
        ages = source_max_ages(entry.data, entry.options)
        errors = {}
        if user_input is not None:
            selected = {}
            for key in ages:
                if (age := valid_max_age(user_input.get(key))) is None:
                    errors[key] = "invalid_age"
                else:
                    selected[key] = age
            if not errors:
                return self.async_create_entry(
                    title="", data={**entry.options, CONF_SOURCE_MAX_AGES: selected}
                )
            ages.update(selected)
        return self.async_show_form(
            step_id="freshness", errors=errors, data_schema=freshness_schema(ages)
        )

    async def async_step_settings(self, user_input=None):
        user = await self._admin_user()
        if user is None:
            return self.async_abort(reason="admin_required")
        options = self.config_entry.options
        errors = {}
        if user_input is not None:
            days = user_input.get("retention_days")
            if (
                isinstance(days, bool)
                or not isinstance(days, (int, float))
                or not 7 <= days <= 365
                or int(days) != days
            ):
                errors["base"] = "invalid_retention"
            elif not isinstance(user_input.get("history_enabled"), bool):
                errors["base"] = "invalid_settings"
            else:
                return self.async_create_entry(
                    title="",
                    data={
                        **options,
                        "history_enabled": user_input["history_enabled"],
                        "retention_days": int(days),
                    },
                )
        coordinator = self._coordinator()
        history = coordinator.history if coordinator else None
        text = await async_summary_text(self.hass, user)
        stats = None
        if history:
            stats = history.status if history.closed else await history.statistics()
        return self.async_show_form(
            step_id="settings",
            description_placeholders={
                "summary": storage_summary(
                    options, stats, bool(history and history.closed), text
                ),
            },
            errors=errors,
            data_schema=probatio.Schema(
                {
                    probatio.Required(
                        "history_enabled", default=options.get("history_enabled", False)
                    ): selector.BooleanSelector(),
                    probatio.Required(
                        "retention_days", default=options.get("retention_days", 90)
                    ): selector.NumberSelector(
                        selector.NumberSelectorConfig(
                            min=7, max=365, step=1, mode=selector.NumberSelectorMode.BOX
                        )
                    ),
                }
            ),
        )

    async def async_step_import_history(self, user_input=None):
        user = await self._admin_user()
        if user is None:
            return self.async_abort(reason="admin_required")
        coordinator = self._coordinator()
        history = coordinator.history if coordinator else None
        if history is None:
            return self.async_abort(reason="history_disabled")
        text = await async_summary_text(self.hass, user)
        importer = history.importer
        menu = ["refresh_import"]
        if importer.running:
            if not importer.cancelled:
                menu.append("cancel_import")
        elif not history.closed:
            menu.append("start_import")
        return self.async_show_menu(
            step_id="import_history",
            menu_options=menu,
            description_placeholders={
                "summary": import_summary(
                    importer.status,
                    text,
                    running=importer.running,
                    cancelling=importer.cancelled,
                    pending=importer.pending,
                ),
            },
        )

    async def async_step_refresh_import(self, user_input=None):
        return await self.async_step_import_history()

    async def async_step_cancel_import(self, user_input=None):
        if not await self._admin():
            return self.async_abort(reason="admin_required")
        coordinator = self._coordinator()
        history = coordinator.history if coordinator else None
        if history is None:
            return self.async_abort(reason="history_disabled")
        if history.importer.running:
            history.importer.cancel()
        return await self.async_step_import_history()

    async def async_step_start_import(self, user_input=None):
        if not await self._admin():
            return self.async_abort(reason="admin_required")
        coordinator = self._coordinator()
        history = coordinator.history if coordinator else None
        if history is None:
            return self.async_abort(reason="history_disabled")
        if history.closed:
            return self.async_abort(reason="storage_not_loaded")
        if user_input is not None:
            days = user_input.get("days")
            if (
                isinstance(days, bool)
                or not isinstance(days, (int, float))
                or not 1 <= days <= 365
                or int(days) != days
            ):
                return self.async_abort(reason="invalid_period")
            try:
                history.importer.start(int(days))
            except ValueError:
                return self.async_abort(reason="import_running")
            return await self.async_step_import_history()
        return self.async_show_form(
            step_id="start_import",
            data_schema=probatio.Schema(
                {
                    probatio.Required(
                        "days", default=history.importer.status.get("requested_days", 7)
                    ): selector.NumberSelector(
                        selector.NumberSelectorConfig(
                            min=1, max=365, step=1, mode=selector.NumberSelectorMode.BOX
                        )
                    ),
                }
            ),
        )

    async def async_step_recover_history(self, user_input=None):
        if not await self._admin():
            return self.async_abort(reason="admin_required")
        c = self._coordinator()
        if c is None or c.history is None:
            return self.async_abort(reason="history_disabled")
        if user_input is not None:
            from .history_store import StorageError

            try:
                await c.history.recover(
                    migrate_legacy=user_input.get("migrate_legacy") is True
                )
            except (StorageError, OSError):
                return self.async_abort(reason="storage_refused")
            return self.async_abort(reason="storage_verified")
        return self.async_show_form(
            step_id="recover_history",
            data_schema=probatio.Schema(
                {
                    probatio.Required(
                        "migrate_legacy", default=False
                    ): selector.BooleanSelector(),
                }
            ),
        )

    async def async_step_export(self, user_input=None):
        if not await self._admin():
            return self.async_abort(reason="admin_required")
        coordinator = self._coordinator()
        if coordinator is None or coordinator.history is None:
            return self.async_abort(reason="history_disabled")
        timezone = self.hass.config.time_zone
        errors = {}
        if user_input is not None:
            from datetime import timedelta

            from homeassistant.components.http.auth import async_sign_path

            try:
                start, end = export_period(
                    user_input.get("period"),
                    user_input.get("start"),
                    user_input.get("end"),
                    user_input.get("clock", "local"),
                    timezone,
                    dt_util.utcnow(),
                )
            except ExportPeriodError as error:
                errors["base"] = "export_" + str(error)
            delivery = user_input.get("delivery", "archive")
            clock = user_input.get("clock", "local")
            format = user_input.get("format", "json")
            roles = user_input.get("roles", sorted(ROLES))
            kinds = user_input.get("kinds", sorted(KINDS))
            if (
                format not in ("csv", "json")
                or delivery not in ("archive", "single_file", "pages")
                or clock not in ("local", "utc")
                or not isinstance(roles, list)
                or not roles
                or not all(isinstance(role, str) for role in roles)
                or set(roles) - ROLES
                or not isinstance(kinds, list)
                or not kinds
                or not all(isinstance(kind, str) for kind in kinds)
                or set(kinds) - KINDS
            ):
                errors["base"] = "export_invalid_filter"
            if not errors:
                # Only fixed keys and validated values can enter the signed href.
                period = (
                    "period=all"
                    if start is None
                    else f"start={start.isoformat().replace('+00:00', 'Z')}"
                    f"&end={end.isoformat().replace('+00:00', 'Z')}"
                )
                url = (
                    f"/api/smart_inverter_thermostat/history/{self.config_entry.entry_id}"
                    f"?{period}&format={format}"
                    f"&anonymize={'true' if user_input.get('anonymize', True) else 'false'}"
                    f"&relative={'true' if user_input.get('relative', True) else 'false'}"
                    f"&roles={','.join(sorted(set(roles)))}"
                    f"&kinds={','.join(sorted(set(kinds)))}"
                )
                expiration = timedelta(minutes=2)
                try:
                    if delivery == "archive":
                        return self.async_show_form(
                            step_id="download_archive",
                            description_placeholders={
                                "download_url": async_sign_path(
                                    self.hass,
                                    f"{url}&archive=true&clock={clock}",
                                    expiration,
                                ),
                            },
                            data_schema=probatio.Schema({}),
                        )
                    paged = async_sign_path(self.hass, url, expiration)
                    if delivery == "single_file":
                        return self.async_show_form(
                            step_id="download_file",
                            description_placeholders={
                                "download_url": async_sign_path(
                                    self.hass, url + "&single_file=true", expiration
                                ),
                                "paged_url": paged,
                            },
                            data_schema=probatio.Schema({}),
                        )
                except KeyError:
                    return self.async_abort(reason="export_auth_required")
                return self.async_show_form(
                    step_id="download",
                    description_placeholders={"download_url": paged},
                    data_schema=probatio.Schema({}),
                )
        values = user_input or {}

        def choices(key, options, suggested):
            return probatio.Optional(
                key, description={"suggested_value": values.get(key, suggested)}
            ), selector.SelectSelector(
                selector.SelectSelectorConfig(
                    options=options,
                    mode=selector.SelectSelectorMode.LIST,
                    translation_key=f"export_{key}",
                )
            )

        return self.async_show_form(
            step_id="export",
            errors=errors,
            description_placeholders={"time_zone": timezone},
            data_schema=probatio.Schema(
                {
                    **dict(
                        (
                            choices("period", [*PRESET_HOURS, "all", "custom"], "24h"),
                            choices("clock", ["local", "utc"], "local"),
                            choices(
                                "delivery",
                                ["archive", "single_file", "pages"],
                                "archive",
                            ),
                        )
                    ),
                    probatio.Optional(
                        "start",
                        description={"suggested_value": values["start"]}
                        if "start" in values
                        else {},
                    ): selector.DateTimeSelector(),
                    probatio.Optional(
                        "end",
                        description={"suggested_value": values["end"]}
                        if "end" in values
                        else {},
                    ): selector.DateTimeSelector(),
                    probatio.Required(
                        "format", default=values.get("format", "json")
                    ): selector.SelectSelector(
                        selector.SelectSelectorConfig(options=["json", "csv"])
                    ),
                    probatio.Required(
                        "anonymize", default=values.get("anonymize", True)
                    ): selector.BooleanSelector(),
                    probatio.Required(
                        "relative", default=values.get("relative", True)
                    ): selector.BooleanSelector(),
                    probatio.Optional(
                        "roles", default=values.get("roles", sorted(ROLES))
                    ): selector.SelectSelector(
                        selector.SelectSelectorConfig(
                            options=[
                                "room",
                                "outdoor",
                                "internal",
                                "group_power",
                                "setpoint",
                                "target_low",
                                "target_high",
                                "desired_temperature",
                                "state",
                                "hvac_action",
                                *AIRFLOW_ROLES,
                                *HEATER_DOMAINS,
                            ],
                            multiple=True,
                            translation_key="export_roles",
                        )
                    ),
                    probatio.Optional(
                        "kinds", default=values.get("kinds", sorted(KINDS))
                    ): selector.SelectSelector(
                        selector.SelectSelectorConfig(
                            options=["raw", "transition", "aggregate"],
                            multiple=True,
                            translation_key="export_kinds",
                        )
                    ),
                }
            ),
        )

    async def async_step_download(self, user_input=None):
        return self.async_abort(reason="export_done")

    async_step_download_file = async_step_download
    async_step_download_archive = async_step_download

    async def async_step_delete_history(self, user_input=None):
        if not await self._admin():
            return self.async_abort(reason="admin_required")
        if user_input is not None:
            if user_input.get("confirm") is not True:
                return self.async_abort(reason="delete_not_confirmed")
            from .history_runtime import HistoryRuntime

            c = self._coordinator()
            if c is None:
                return self.async_abort(reason="history_disabled")
            history = c.history or HistoryRuntime(c)
            from .history_store import StorageError

            try:
                await history.reset()
            except (StorageError, OSError):
                return self.async_abort(reason="delete_refused")
            return self.async_abort(reason="history_deleted")
        return self.async_show_form(
            step_id="delete_history",
            data_schema=probatio.Schema(
                {
                    probatio.Required(
                        "confirm", default=False
                    ): selector.BooleanSelector(),
                }
            ),
        )
