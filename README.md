# ФЭО: ФГИС ОПВК orders → MySQL → Bitrix24

Downloads waste-transportation orders from ФГИС ОПВК (gisopvk.ru), stores them in MySQL (database `fgis_feo`)
and creates, fills and updates cards of the ФЭО smart process (entity type 137) in Bitrix24.
It also has read-only tools for the ФГИС API: an API structure probe, a telemetry download and list exports.

## Setup

Dependencies are managed by [uv](https://docs.astral.sh/uv/) (`pyproject.toml` + pinned versions in `uv.lock`):

```powershell
git clone https://github.com/unklex/feo_order_pipeline.git
cd feo_order_pipeline
uv sync                       # creates .venv and installs packages (and Python 3.13 if needed)
Copy-Item .env.example .env   # then fill in .env
```

After a `git pull`, run `uv sync` again. To add a package: `uv add <package>` (updates `pyproject.toml` and
`uv.lock`; commit both). Google Chrome is required (login to gisopvk.ru goes through Selenium).

Database access: inside the internal network set `DB_USE_SSH=0` and `DB_HOST=<internal IP of the DB server>`;
from outside, `DB_USE_SSH=1` plus the `SSH_*` variables. The statuses step (`update_orders_daily.py`) uses the
second gateway `SSH_ALT_*`. All variables are described in `.env.example`.

## Running the UI

```powershell
uv run streamlit run app.py
```

It opens http://localhost:8501 (bound to 127.0.0.1 only, see `.streamlit/config.toml`). Tabs:

- **Запуск** (Run):
  - **Добавить и заполнить** (Add and fill): new orders — download → import into DB → create Bitrix cards →
    fetch bids from ФГИС → fill cards → statuses → status history. Bids that were parsed but not filled are
    requested again.
  - **Обновить статусы** (Update statuses): download → status, history, amount and transport tasks in the
    cards → status history. The «Не скачивать заново» checkbox reuses the latest full export.
  - **Войти в ФГИС** (Log in to ФГИС): opens Chrome; after you log in to gisopvk.ru the window closes and the
    cookies are saved. Needed when a run stops with «Нужен вход в ФГИС».
- **Данные** (how many orders are at which stage, statuses in the export) and **Журнал Битрикс** (what was sent
  to which cards, errors, card links).
- **API ФГИС**, **Телеметрия**, **Выгрузки** — the read-only API tools described below.

A run is a separate process (`pipeline.py`): closing the browser tab does not stop it.

## Same from the console

```powershell
uv run login_fgis.py                    # log in to ФГИС (if the session expired); --check only checks it
uv run pipeline.py add                  # new orders, full scenario
uv run pipeline.py statuses             # statuses
uv run pipeline.py statuses --skip-download
```

Exit codes: 0 — success, 3 — ФГИС login required, 1 — error. If a step finishes but some cards or bids were
not processed (step exit code 4, ⚠️ in the UI), the next steps still run, but the whole run ends with code 1;
details are in the run log and in the «Журнал Битрикс» tab.

Daily status update: Windows Task Scheduler, program `.venv\Scripts\python.exe`, arguments
`pipeline.py statuses`, working directory = the project folder.

Individual steps can still be run on their own via `uv run` (they ask questions in the console):
`0_step0_get_orders.py`, `1_step0_1_import_to_db.py`, `new_2.1_sync_orders_transportation.py`,
`1_step0_2.1_collects_bids.py`, `fill db.py`, `update_orders_daily.py`, `status_history.py`.

Both scenarios end by loading the status history from the export into the `order_status_history` table
(`status_history.py`; the table is created on first run, reloading the same export adds no duplicates).
Time spent at each stage and returns for rework are computed from it.

When ФГИС re-creates a transportation, the bid gets a new transportation ID and the old one moves to a service
record with status `old`. The import moves the bid's row (and its card) to the new transportation, resets the
"loaded/filled" flags so the card is filled again, and records the old ID in `replaced_transports`; the old ID
does not get its own row or card.

## Read-only ФГИС API tools

**API structure** (endpoint fields, which sort/filter/include parameters work, response times):
`uv run api_probe.py` or the «Исследовать API» button on the **API ФГИС** tab. Report:
`reports/api_probe_<time>/report.md` (plus `report.json` and `samples/`; md/json/zip downloads in the UI).

**Telemetry** (vehicle track points): the **Телеметрия** tab or the console:

```powershell
uv run telemetry_download.py --from 2025-01-01 --out D:\telemetry_full --dry-run   # count only
uv run telemetry_download.py --from 2025-01-01 --out D:\telemetry_full             # download
```

Output in the `--out` folder (default `telemetry/`): points in `telemetry_<time>.csv.gz`, plus `summary.csv` and
`vehicles.csv`. A repeated run downloads only what is missing (also after an expired login or a stop).
It replaces `telemetry_export.py` + `opvk-export.exe`: same API and windows, no exe needed.

**List exports**: the **Выгрузки** tab lists every endpoint from the API roots (drivers —
`/filterapi/v1/driver/`, transport tasks, trips, contracts, documents, reference lists…) with search and
selection. Each export goes to `exports/<name>_<time>/records.json` (as returned by the API) and `records.csv`
(for Excel). Console: `uv run api_export.py drivers` or `--target name=https://gisopvk.ru/…/`; built-in short
names: `drivers`, `vehicles`, `driver_tasks`, `trip_reports`, `contracts_transportation`, `licenses`. The
endpoint list is `api_endpoints.json`; `--refresh-endpoints` re-reads it from ФГИС into
`reports/api_endpoints_live.json`. Exports contain personal data and are not committed.

## Tests

```powershell
uv run pytest
```

`tests/test_import_one_per_bid.py` imports `1_step0_1_import_to_db.py`, which requires `DB_NAME`, `DB_USER` and
`DB_PASSWORD` to be set (a filled `.env` or dummy values); no database connection is made.

## Files

| What | Where |
|---|---|
| Full order export | `gisopvk_webapi_<date>_<time>_1-<N>.jsonl.gz` in the project folder (only the latest is kept) |
| Parsed bids waiting to be filled | `batch_*.json` in the project folder |
| Processed exports and bids | `archive/<YYYY-MM-DD>/`, deleted after `ARCHIVE_KEEP_DAYS` (30) days |
| Run logs | `logs/pipeline_*.log`, `logs/pipeline_state.json` |
| Bitrix call log | `logs/audit_<script>_<time>.jsonl` (one line per event) |

`.env`, cookies, exports, bids, archive, reports and logs are not committed (see `.gitignore`).
