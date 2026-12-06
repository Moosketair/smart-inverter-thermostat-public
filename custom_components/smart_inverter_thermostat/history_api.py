"""Native authenticated export; fixed filenames, no arbitrary filesystem paths."""

import asyncio
import errno
import zlib

from aiohttp import web
from homeassistant.components.http import HomeAssistantView, require_admin
from homeassistant.loader import async_get_integration
from homeassistant.util import dt as dt_util

from .const import DOMAIN
from .history_archive import DOWNLOAD_SECONDS, EmptyArchiveError
from .history_export import ExportContinuityError, ExportLimitError
from .history_store import StorageError

_ARCHIVE_ERRORS = {
    "export_empty": (
        404,
        "Aucune donnée conservée ne correspond à la sélection.",
        "No retained data matches the selection.",
    ),
    "export_busy": (
        429,
        "Un export est déjà en cours. Réessayez après sa fin.",
        "An export is already running. Try again once it finishes.",
    ),
    "export_limit": (
        413,
        "Limite de taille, de lignes ou de temps atteinte. Réduisez la sélection.",
        "Size, row or time limit reached. Narrow the selection.",
    ),
    "export_space": (
        507,
        "Espace disque ou capacité de fichiers insuffisante pour préparer l’archive.",
        "Not enough disk space or filesystem file capacity to prepare the archive.",
    ),
    "export_failed": (
        500,
        "La création de l’archive a échoué. Relancez l’export.",
        "Archive generation failed. Start a new export.",
    ),
    "export_unavailable": (
        409,
        "L’archive est indisponible. Vérifiez le stockage de l’historique.",
        "The archive is unavailable. Check history storage.",
    ),
    "export_interrupted": (
        409,
        "Export interrompu ou historique modifié. Aucune archive n’a été fournie ; relancez l’export.",
        "Export interrupted or history changed. No archive was sent; start a new export.",
    ),
    "export_invalid_filter": (
        400,
        "Vérifiez la période, le format et les filtres.",
        "Check the period, format and filters.",
    ),
}


class HistoryExportView(HomeAssistantView):
    url = "/api/smart_inverter_thermostat/history/{entry_id}"
    name = "api:smart_inverter_thermostat:history"
    requires_auth = True

    def __init__(self):
        self._archive_active = False

    def _archive_error(self, code, reason=None):
        status, fr, en = _ARCHIVE_ERRORS[code]
        payload = {"error": reason or code, "message": {"fr": fr, "en": en}}
        if status == 409:
            payload["restart_required"] = True
        response = self.json(payload, status)
        response.headers["Cache-Control"] = "no-store"
        return response

    async def _archive(self, request, history, start, end, **filters):
        if self._archive_active:
            return self._archive_error("export_busy")
        self._archive_active = True
        try:
            integration = await async_get_integration(request.app["hass"], DOMAIN)
            entries = request.app["hass"].config_entries.async_entries(DOMAIN)
            storage_entries = max(
                1, sum(bool(entry.options.get("history_enabled")) for entry in entries)
            )

            def abandoned():
                return request.transport is None or request.transport.is_closing()

            async with history.archive_download(
                start,
                end,
                **filters,
                version=str(integration.version),
                abandoned=abandoned,
                storage_entries=storage_entries,
            ) as (size, read):
                response = web.StreamResponse(
                    headers={
                        "Content-Type": "application/zip",
                        "Content-Disposition": 'attachment; filename="sit-history.zip"',
                        "Content-Length": str(size),
                        "Cache-Control": "no-store",
                        "X-Content-Type-Options": "nosniff",
                    }
                )
                try:
                    async with asyncio.timeout(DOWNLOAD_SECONDS):
                        await response.prepare(request)
                        remaining = size
                        while remaining:
                            if abandoned() or not (chunk := await read()):
                                raise ConnectionError
                            await response.write(chunk)
                            remaining -= len(chunk)
                        await response.write_eof()
                except (TimeoutError, OSError, asyncio.CancelledError) as error:
                    # The headers may already be sent. A truncated fixed-length
                    # response must fail at the client, not look like a valid ZIP.
                    if request.transport is not None:
                        request.transport.abort()
                    if isinstance(error, asyncio.CancelledError):
                        raise
                return response
        except EmptyArchiveError:
            return self._archive_error("export_empty")
        except ExportContinuityError:
            return self._archive_error("export_interrupted")
        except ExportLimitError as error:
            if str(error) == "export_busy":
                return self._archive_error("export_busy")
            return self._archive_error("export_limit", str(error))
        except StorageError:
            return self._archive_error("export_unavailable")
        except (OSError, zlib.error) as error:
            if isinstance(error, OSError) and error.errno in (
                errno.ENOSPC,
                errno.EDQUOT,
            ):
                return self._archive_error("export_space")
            if isinstance(error, OSError) and error.errno in (
                errno.EOPNOTSUPP,
                errno.EISDIR,
                errno.EINVAL,
            ):
                return self._archive_error("export_unavailable")
            return self._archive_error("export_failed")
        except ValueError:
            return self._archive_error("export_invalid_filter")
        finally:
            self._archive_active = False

    @require_admin
    async def get(self, request, entry_id):
        archive = request.query.get("archive") == "true"
        hass = request.app["hass"]
        entry = hass.config_entries.async_get_entry(entry_id)
        if entry is None or entry.domain != DOMAIN:
            return self.json({"error": "not_found"}, 404)
        try:
            history = entry.runtime_data.history
        except AttributeError:
            history = None
        if history is None:
            if archive:
                return self._archive_error("export_unavailable")
            return self.json({"error": "history_disabled"}, 409)
        try:
            cursor = request.query.get("cursor")
            all_history = request.query.get("period") == "all"
            is_range = cursor is None and not all_history
            start = (
                dt_util.parse_datetime(request.query.get("start", ""))
                if is_range
                else None
            )
            end = (
                dt_util.parse_datetime(request.query.get("end", ""))
                if is_range
                else None
            )
            if is_range and (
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
            filters = dict(
                format=format,
                anonymize=request.query.get("anonymize", "true") != "false",
                relative_time=request.query.get("relative", "true") != "false",
                roles=request.query["roles"].split(",")
                if "roles" in request.query
                else None,
                kinds=request.query["kinds"].split(",")
                if "kinds" in request.query
                else None,
                all_history=all_history,
            )
            single_file = request.query.get("single_file") == "true"
            if archive:
                clock = request.query.get("clock", "utc")
                if cursor is not None or single_file or clock not in ("local", "utc"):
                    raise ValueError("archive")
                return await self._archive(
                    request, history, start, end, clock=clock, **filters
                )
            payload, following, format = await history.export_page(
                start,
                end,
                **filters,
                page_size=int(request.query.get("page_size", "1000")),
                cursor=cursor,
                single_file=single_file,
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
            if archive:
                return self._archive_error("export_invalid_filter")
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
