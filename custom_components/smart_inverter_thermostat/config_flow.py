"""Native configuration and reconfiguration of a passive observer."""

from typing import Any

import probatio
from homeassistant.config_entries import (
    ConfigFlow,
    ConfigFlowResult,
    OptionsFlowWithReload,
)
from homeassistant.core import callback
from homeassistant.helpers import selector

from .const import (
    CONF_CLIMATE,
    CONF_MAX_AGE,
    CONF_OUTDOOR,
    CONF_POWER,
    CONF_REFERENCE,
    CONF_ROOM,
    DEFAULT_MAX_AGE,
    DOMAIN,
)
from .ha_adapter import resolve_sources, stable_sources, validate_sources


def configuration_schema(defaults: dict[str, Any]) -> probatio.Schema:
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
    fields[
        probatio.Required(
            CONF_MAX_AGE, default=defaults.get(CONF_MAX_AGE, DEFAULT_MAX_AGE)
        )
    ] = selector.NumberSelector(
        selector.NumberSelectorConfig(
            min=60, max=86400, step=1, mode=selector.NumberSelectorMode.BOX
        )
    )
    return probatio.Schema(fields)


class SITConfigFlow(ConfigFlow, domain=DOMAIN):
    """One observed split, one room probe and one physical meter per entry."""

    VERSION = 1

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

    async def _async_configure(
        self, step: str, user_input: dict[str, Any] | None
    ) -> ConfigFlowResult:
        """Validate all fields and reject cross-entry ownership conflicts."""
        entry = self._get_reconfigure_entry() if step == "reconfigure" else None
        errors = {}
        if user_input is not None:
            errors = validate_sources(self.hass, user_input)
            sources = resolve_sources(self.hass, user_input)
            for other in self._async_current_entries():
                if entry and other.entry_id == entry.entry_id:
                    continue
                existing = resolve_sources(self.hass, other.data)
                if sources[CONF_CLIMATE] == existing.get(CONF_CLIMATE):
                    errors[CONF_CLIMATE] = "already_configured"
                if sources.get(CONF_POWER) and sources[CONF_POWER] == existing.get(
                    CONF_POWER
                ):
                    errors[CONF_POWER] = "meter_in_use"
            if not errors:
                data = stable_sources(self.hass, user_input)
                unique_id = data[CONF_CLIMATE]
                await self.async_set_unique_id(unique_id)
                title = sources[CONF_CLIMATE]
                if entry:
                    return self.async_update_reload_and_abort(
                        entry, unique_id=unique_id, data=data, title=title
                    )
                self._abort_if_unique_id_configured()
                return self.async_create_entry(title=title, data=data)
        defaults = dict(entry.data) if entry else {}
        if user_input is not None:
            defaults = user_input
        return self.async_show_form(
            step_id=step, data_schema=configuration_schema(defaults), errors=errors
        )


class HistoryOptionsFlow(OptionsFlowWithReload):
    """Native admin-only settings, import/cancel, confirmed delete and export."""

    async def _admin(self):
        from homeassistant.helpers.http import current_request

        # HA 2026.11.1 options HTTP views pass an empty flow context.
        # Authenticate against the actual request, not a presumed user_id.
        request = current_request.get()
        if request is not None:
            user = request.get("hass_user")
            return user is not None and user.is_admin
        user_id = self.context.get("user_id")
        user = await self.hass.auth.async_get_user(user_id) if user_id else None
        return user is not None and user.is_admin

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
                "settings",
                "import_history",
                "export",
                "recover_history",
                "delete_history",
            ],
        )

    async def async_step_settings(self, user_input=None):
        if not await self._admin():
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
        return self.async_show_form(
            step_id="settings",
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
        if not await self._admin():
            return self.async_abort(reason="admin_required")
        coordinator = self._coordinator()
        history = coordinator.history if coordinator else None
        if history is None:
            return self.async_abort(reason="history_disabled")
        if user_input is not None:
            if user_input.get("cancel", False):
                history.importer.cancel()
            else:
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
            return self.async_abort(reason="import_requested")
        return self.async_show_form(
            step_id="import_history",
            description_placeholders={
                "progress": str(history.importer.status),
            },
            data_schema=probatio.Schema(
                {
                    probatio.Required("days", default=7): selector.NumberSelector(
                        selector.NumberSelectorConfig(
                            min=1, max=365, step=1, mode=selector.NumberSelectorMode.BOX
                        )
                    ),
                    probatio.Required(
                        "cancel", default=False
                    ): selector.BooleanSelector(),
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
        if user_input is not None:
            from datetime import timedelta

            from homeassistant.components.http.auth import async_sign_path
            from homeassistant.util import dt as dt_util

            start = dt_util.parse_datetime(user_input.get("start", ""))
            end = dt_util.parse_datetime(user_input.get("end", ""))
            format = user_input.get("format", "json")
            from .history import ROLES
            from .history_export import KINDS

            roles = user_input.get("roles", sorted(ROLES))
            kinds = user_input.get("kinds", sorted(KINDS))
            if (
                start is None
                or end is None
                or start.utcoffset() is None
                or end.utcoffset() is None
                or start > end
                or format not in ("csv", "json")
                or not isinstance(roles, list)
                or not roles
                or set(roles) - ROLES
                or not isinstance(kinds, list)
                or not kinds
                or set(kinds) - KINDS
            ):
                return self.async_abort(reason="invalid_period")
            # Fixed keys; ISO values contain no arbitrary URL path or filename.
            period_start = dt_util.as_utc(start).isoformat().replace("+00:00", "Z")
            period_end = dt_util.as_utc(end).isoformat().replace("+00:00", "Z")
            url = (
                f"/api/smart_inverter_thermostat/history/{self.config_entry.entry_id}"
                f"?start={period_start}&end={period_end}&format={format}"
                f"&anonymize={'true' if user_input.get('anonymize', True) else 'false'}"
                f"&relative={'true' if user_input.get('relative', True) else 'false'}"
                f"&roles={','.join(sorted(set(roles)))}"
                f"&kinds={','.join(sorted(set(kinds)))}"
            )
            try:
                url = async_sign_path(self.hass, url, timedelta(minutes=2))
            except KeyError:
                return self.async_abort(reason="export_auth_required")
            return self.async_show_form(
                step_id="download",
                description_placeholders={"download_url": url},
                data_schema=probatio.Schema({}),
            )
        return self.async_show_form(
            step_id="export",
            data_schema=probatio.Schema(
                {
                    probatio.Required("start"): selector.TextSelector(),
                    probatio.Required("end"): selector.TextSelector(),
                    probatio.Required(
                        "format", default="json"
                    ): selector.SelectSelector(
                        selector.SelectSelectorConfig(options=["json", "csv"])
                    ),
                    probatio.Required(
                        "anonymize", default=True
                    ): selector.BooleanSelector(),
                    probatio.Required(
                        "relative", default=True
                    ): selector.BooleanSelector(),
                    probatio.Optional("roles"): selector.SelectSelector(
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
                            ],
                            multiple=True,
                        )
                    ),
                    probatio.Optional("kinds"): selector.SelectSelector(
                        selector.SelectSelectorConfig(
                            options=["raw", "transition", "aggregate"], multiple=True
                        )
                    ),
                }
            ),
        )

    async def async_step_download(self, user_input=None):
        return self.async_abort(reason="export_done")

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
