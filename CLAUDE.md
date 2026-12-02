# CLAUDE.md — feo_order_pipeline

ПРОМРЕО's ФЭО pipeline: downloads transportation orders from ФГИС ОПВК (gisopvk.ru), keeps them in MySQL
(`fgis_feo`) and creates/fills/updates ФЭО smart-process cards (entity type 137) in Bitrix24. Plus read-only
ФГИС API tools (API probe, telemetry download, list exports). A set of Python scripts plus a Streamlit UI,
run on a Windows PC (not deployed to a server).

## Run / test / deploy

- Setup and full usage: [README.md](README.md). Short version: `uv sync`, copy `.env.example` to `.env`.
- UI: `uv run streamlit run app.py` (http://localhost:8501, bound to 127.0.0.1).
- Console: `uv run pipeline.py add | statuses [--skip-download]`; login: `uv run login_fgis.py [--check]`.
- Tests: `uv run pytest` (testpaths = `tests/`). `DB_NAME`, `DB_USER`, `DB_PASSWORD` must be set (a `.env` or
  dummy values), because `tests/test_import_one_per_bid.py` imports `1_step0_1_import_to_db.py`, which
  requires them at import time. No linter is configured in `pyproject.toml`.
- Deploy: none. "Deploying" is `git pull` + `uv sync` on the PC that runs it; daily statuses run from Windows
  Task Scheduler (`.venv\Scripts\python.exe pipeline.py statuses`, working dir = project folder).

## Architecture in one paragraph

`pipeline.py` runs scenario steps as subprocesses with `FEO_NONINTERACTIVE=1` and writes
`logs/pipeline_<time>.log` + `logs/pipeline_state.json`; `app.py` starts `pipeline.py` and reads that state.
Steps (see `STEPS` in `pipeline.py`): `0_step0_get_orders.py` (download) → `1_step0_1_import_to_db.py`
(import into `new_webapi_orders_transportation`) → `new_2.1_sync_orders_transportation.py` (create cards) →
`1_step0_2.1_collects_bids.py` (bids → `batch_*.json`) → `fill db.py` (fill cards) → `update_orders_daily.py`
(statuses) → `status_history.py` (`order_status_history`). Shared helpers: `pipeline_common.py` (exit codes,
archive), `env_config.py` (loads `.env`), `db_tunnel.py` (SSH tunnel or direct DB), `bitrix_config.py`
(webhook client), `audit_log.py` (JSONL audit log), `gisopvkwebapiparser.py` / `auth.py` / `login_fgis.py`
(ФГИС session via Selenium, cookies in `gisopvk_webapi_cookies.json`).

## Conventions and gotchas

- Exit codes (`pipeline_common.py`): 0 ok, 1 failed, 3 `EXIT_AUTH_REQUIRED` (ФГИС login needed),
  4 `EXIT_PARTIAL` (step done with per-item errors: next steps still run, the run ends with 1).
- Under `FEO_NONINTERACTIVE=1` a script must never call `input()`: stdin is `DEVNULL`, so it would fail.
- Script file names start with digits or contain spaces (`fill db.py`) — they are not importable modules;
  tests load them with `importlib.util.spec_from_file_location`.
- Two SSH gateways: most steps use `SSH_*`; `update_orders_daily.py` and `debug_update.py` use `SSH_ALT_*`.
  `DB_USE_SSH=0` skips the tunnel. Secrets (`BITRIX_WEBHOOK_URL`, DB/SSH passwords) live only in `.env`.
- Env vars used in code but not in `.env.example`: `LOG_DIR` (default `logs/`), `TELEMETRY_DIR` (UI default
  telemetry folder), `FEO_NONINTERACTIVE` (set by `pipeline.py`), `WORK_DIR` (only `diff/update_feo_fields.py`).
- Cards are linked to orders by `bid_id`, never by the internal PK `id` (that join once updated the wrong
  cards — see the docstring of `debug_update.py`).
- A re-created ФГИС transportation is re-keyed on import (old ID → `replaced_transports`), not added as a
  new row.
- API tools (`api_probe.py`, `api_export.py`, `telemetry_download.py`) are GET-only and talk only to
  gisopvk.ru. `exports/`, `telemetry/`, `reports/`, `logs/`, `*.csv`, `*.xlsx` hold personal/order data and are
  git-ignored — never commit them.
- The UI triggers writes to Bitrix24 and has no auth: keep it bound to 127.0.0.1.
- Legacy / manual scripts (not part of the pipeline): `test_api.py` (manual endpoint tester, not a pytest
  test), `telemetry_export.py` (wrapper for the external `opvk-export.exe`, superseded by
  `telemetry_download.py`), `debug_update.py`, `diff/update_feo_fields.py` (needs external modules via
  `WORK_DIR`).
- Comments, logs and UI strings are in Russian; keep literal UI strings as they are when quoting them.

## Doc map

- [CLAUDE.md](CLAUDE.md) — this file: quick orientation and rules for AI agents.
- [README.md](README.md) — for humans: purpose, setup, UI and console usage, API tools, data files.
- [docs/STATE.md](docs/STATE.md) — current state of the project and recent changes; updated each session.
- `.env.example` (not markdown) — every configuration variable with comments.

## Rule

When you change code that affects anything documented, update the doc in the same commit. Update docs/STATE.md at the end of each session.
