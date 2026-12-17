# Read-only account audit

Deterministic, read-only scoring of the suite's Telegram accounts.  Nothing in
this package sends to users, joins chats, imports contacts or mutates account
state.  The single optional Telegram write is the SpamBot `/start` probe, and it
is disabled by default.

## Phases

| Phase | File | Output | Check |
| --- | --- | --- | --- |
| 0 | `p0_spec.py` | `schema/*.json` | `python -m audit.p0_spec` |
| 1 | `p1_registry.py` | `audit_data/sessions.json` | `python -m audit.p1_registry` |
| 2 | `p2_collect.py` | `audit_data/accounts_raw.jsonl` | `python -m audit.p2_collect --limit 1` |
| 3 | `p3_score.py` | `audit_data/scores.jsonl` | `python -m audit.p3_score` |
| 4 | `p4_export.py` | `bucket_{A,B,C,D,unscored}.csv` + manifest | `python -m audit.p4_export` |
| 5 | `p5_collect.py` | `audit_data/dialogs/*.jsonl`, `media/*.jsonl` | `python -m audit.p5_collect --limit 1` |
| 6 | `p6_entities.py` | `audit_data/entities.json`, `overlap.json` | `python -m audit.p6_entities` |
| 7 | `api.py` + React Extraction section | `/api/audit/*` + UI table | `python -m pytest tests` |
| 8 | `ops.py` | `audit_data/logs/ops.jsonl` | `python -m audit.ops --once` |

Every phase prints `P<phase> PASS` or `FAIL` and exits non-zero on failure.

## Configuration

All settings are environment variables (see `audit/config.py`):

- `AUDIT_SPAMBOT_ENABLED` (default `false`) — live `/start` probe.
- `AUDIT_MEDIA_DOWNLOAD` (default `false`) — metadata only.
- `AUDIT_SCHEDULER_ENABLED` (default `false`) — interval scheduler.
- `AUDIT_MONGO_ENABLED` (default `true`) — mirror to `audit_*` collections.
- `AUDIT_MAX_ACCOUNTS_PER_RUN` (default `1`).

## Storage

Mongo is canonical when reachable (`audit_sessions`, `audit_accounts`,
`audit_scores`, `audit_entities`, `audit_media`, `audit_jobs`, `audit_runs`).
The files under `audit_data/` are the phase contract and the export surface.
Existing collections and engines are never modified.

Phone numbers and account details are stored and displayed raw — nothing is
hashed or masked.

## Scoring

Caps: HEALTH 25, AUDIENCE 25, CONTROL 25, DATA 15, ASSET 10.
Buckets: A >= 70, B >= 45, C >= 25, D < 25.  Hard overrides: invalid session -> D,
owned channel -> minimum B.  Missing data counts as 0 and lowers
`data_completeness` instead of being guessed.  Accounts with no collected record
are exported as unscored (`bucket=null`, `status=needs_rescrape`).

## UI

The audit table lives inside the existing React **Extraction** page
(`frontend/src/PanelPages.jsx`), not a separate page.  After editing the frontend
run `npm run build` in `frontend/`.
