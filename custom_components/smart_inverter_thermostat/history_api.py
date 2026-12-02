"""Native authenticated export; fixed filenames, no arbitrary filesystem paths."""

from homeassistant.components.http import HomeAssistantView, require_admin
from homeassistant.util import dt as dt_util

from .const import DOMAIN
from .history_export import ExportContinuityError, ExportLimitError
from .history_store import StorageError


class HistoryExportView(HomeAssistantView):
    url = "/api/smart_inverter_thermostat/history/{entry_id}"
    name = "api:smart_inverter_thermostat:history"
    requires_auth = True

    @require_admin
    async def get(self, request, entry_id):
        hass = request.app["hass"]
        entry = hass.config_entries.async_get_entry(entry_id)
        if entry is None or entry.domain != DOMAIN:
            return self.json({"error": "not_found"}, 404)
        try:
            history = entry.runtime_data.history
        except AttributeError:
            history = None
        if history is None:
            return self.json({"error": "history_disabled"}, 409)
        try:
            cursor = request.query.get("cursor")
            start = (
                dt_util.parse_datetime(request.query.get("start", ""))
                if cursor is None
                else None
            )
            end = (
                dt_util.parse_datetime(request.query.get("end", ""))
                if cursor is None
                else None
            )
            if cursor is None and (
                start is None
                or end is None
                or start.utcoffset() is None
                or end.utcoffset() is None
                or start > end
            ):
                raise ValueError("period")
            format = request.query.get("format", "json")
            if format not in ("json", "csv"):
                raise ValueError("format")
            payload, following, format = await history.export_page(
                start,
                end,
                format=format,
                anonymize=request.query.get("anonymize", "true") != "false",
                relative_time=request.query.get("relative", "true") != "false",
                roles=request.query["roles"].split(",")
                if "roles" in request.query
                else None,
                kinds=request.query["kinds"].split(",")
                if "kinds" in request.query
                else None,
                page_size=int(request.query.get("page_size", "1000")),
                cursor=cursor,
                single_file=request.query.get("single_file") == "true",
            )
        except ExportLimitError as error:
            response = self.json(
                {
                    "error": str(error),
                    "message": {
                        "fr": "Aucun fichier partiel. Réduisez la période ou utilisez le lien paginé.",
                        "en": "No partial file was sent. Shorten the period or use the paginated link.",
                    },
                },
                413,
            )
            response.headers["Cache-Control"] = "no-store"
            return response
        except ExportContinuityError as error:
            return self.json({"error": str(error), "restart_required": True}, 409)
        except (KeyError, ValueError, StorageError):
            return self.json({"error": "invalid_request_or_export_limit"}, 400)
        response = self.json({})
        if isinstance(payload, bytes):
            response.body = payload
        else:
            response.text = payload
        response.content_type = "text/csv" if format == "csv" else "application/json"
        response.headers["Content-Disposition"] = (
            f'attachment; filename="sit-history.{format}"'
        )
        response.headers["Cache-Control"] = "no-store"
        response.headers["X-Content-Type-Options"] = "nosniff"
        if following:
            from datetime import timedelta

            from homeassistant.components.http.auth import async_sign_path
            from homeassistant.components.http.const import KEY_HASS_REFRESH_TOKEN_ID

            path = (
                f"/api/smart_inverter_thermostat/history/{entry_id}?cursor={following}"
            )
            token = request.get(KEY_HASS_REFRESH_TOKEN_ID)
            if token:
                path = async_sign_path(
                    hass, path, timedelta(minutes=2), refresh_token_id=token
                )
            # Without a native HA refresh token this path still requires admin
            # authentication; it is never an unauthenticated export capability.
            response.headers["Link"] = f'<{path}>; rel="next"'
            response.headers["X-SIT-Next-Cursor"] = following
        return response


def register_view(hass):
    """Only register against an existing native HTTP component."""
    if "http" in hass.config.components and not hass.data.get(DOMAIN + "_view"):
        hass.http.register_view(HistoryExportView())
        hass.data[DOMAIN + "_view"] = True
