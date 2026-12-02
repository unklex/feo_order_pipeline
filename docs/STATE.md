# Project state

_Last updated: 2026-12-02 (documentation audit). Derived from the code and `git log` on `main` (43e2f1b)._

## What works now

- Two pipeline scenarios via `pipeline.py` / the Streamlit UI (`app.py`): `add` (download → import → create
  cards → bids → fill → statuses → status history) and `statuses` (download → statuses → status history).
- ФГИС login through Chrome (`login_fgis.py`, «Войти в ФГИС» button); exit code 3 when it has expired.
- Status history in `order_status_history`; re-created transportations re-keyed via `replaced_transports`.
- Read-only API tools with UI tabs: `api_probe.py` (API ФГИС), `telemetry_download.py` (Телеметрия),
  `api_export.py` (Выгрузки).
- Tests: `uv run pytest` → 37 passed, 2 skipped (the skipped ones need a local `chk_24h/` opvk-export
  folder); `DB_NAME`/`DB_USER`/`DB_PASSWORD` must be set for collection.

## Recent changes (git log)

- 2026-11-20: `.env.example` points `SSH_HOST` at the new paris IP (PR #1).
- 2026-10-30: login check accepts stencilapi "results" replies; statuses skip the transport fallback when
  every row matched by bid.
- 2026-10-28: `api_export --latest` takes the newest N records by id.
- 2026-10-27: telemetry download in Python + Телеметрия tab; Выгрузки tab explores every API endpoint;
  CSV exports use `;` and are protected against Excel formulas.
- 2026-10-24: `api_probe.py` and the API ФГИС tab.
- 2026-10-23: Streamlit UI and one-command pipeline; switched to uv; cards linked by bid; status history.

## Open points

- Nothing tracked in the repo. Legacy scripts (`test_api.py`, `telemetry_export.py`, `debug_update.py`,
  `diff/update_feo_fields.py`) remain but are not part of the pipeline.
