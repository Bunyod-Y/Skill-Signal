# SkillSignal Operations Runbook

Covers the Phase 8 Lakeflow job `SkillSignal - Daily Market Intelligence` (job id **1101491943302956**) and the Phase 9 read-only Streamlit app `skill-signal-app` (§9). Companion documents: `docs/architecture.md` (design), `docs/data-contracts.md` (contracts incl. §11 pipeline tables).

## 1. The job

* **Task graph**: `preflight_validation` → `bronze_ingestion` → `silver_processing` → `gold_publication` (each `run_if: ALL_SUCCESS`), plus `run_finalization` depending on all four with `run_if: ALL_DONE` — it executes and records the outcome even when upstream fails or is skipped.
* **Compute**: serverless job environment `skillsignal-default` (environment_version 6, dependency `requests`). Free Edition: serverless-only, ≤5 concurrent job tasks (the DAG is sequential).
* **Schedule**: daily 03:00 Asia/Tashkent, quartz `0 0 3 * * ?`, `max_concurrent_runs=1`, **PAUSED** — activation requires explicit user approval (§7).
* **Task scripts**: thin wrappers in `jobs/` that call `src/orchestration/` (no business logic in the job itself).

### Job parameters (safe defaults)

| Parameter | Default | Notes |
| --- | --- | --- |
| environment | `prod` | `dry_run` forces `test` |
| execution_mode | `reprocess_existing` | `dry_run` / `reprocess_existing` / `daily_ingestion` |
| sources | `adzuna,remotive` | comma-separated |
| processing_date | (empty) | informational reference date |
| allow_external_calls | `false` | master gate for ALL external requests |
| snapshot_id | (empty = auto) | explicit Gold snapshot id for retry/repair |

`pipeline_run_id` is not a free parameter — every task receives `pipeline-{{job.run_id}}`.

## 2. Running the pipeline manually

**Safe reprocess (zero external calls, idempotent)** — the default. Jobs UI → job → Run Now, or `POST /api/2.1/jobs/run-now {"job_id": 1101491943302956}`. Proven safe 2026-12-22 (run 607851715439060): Bronze does not fetch, Silver is an exact no-op when data is unchanged, Gold skips publication when Silver matches the published snapshot. Verified: all 16 production row counts and the Silver checksum identical before/after.

**dry_run** — set `execution_mode=dry_run` (environment is forced to `test`; a `prod` mismatch fails preflight). MockAdapter fixtures land in `skillsignal.test` only; synthetic data physically cannot reach production.

**daily_ingestion** — the full workflow. External requests happen ONLY when ALL of: mode is `daily_ingestion` AND `allow_external_calls=true` AND the source is enabled AND its budget row is active AND storage policy allows. Both sources are currently disabled, and the Adzuna allowance is unknown — an unknown allowance is NEVER authorization. See §5 before touching this mode.

## 3. Reading run evidence

Primary sources (in order):

1. `skillsignal.metadata.pipeline_runs` — one row per pipeline run: status (`running`/`succeeded`/`partial`/`failed`/`interrupted`), timestamps, task_summary, metrics rollup (api_calls_used, per-task metrics), param errors, primary error.
2. `skillsignal.metadata.pipeline_task_runs` — per task: status, start/end, metrics VARIANT, error text.
3. Jobs UI run history — the OUTERMOST evidence layer (covers workload-level crashes that happen before any recording, e.g. import errors).
4. Existing tables: `metadata.query_manifests` (per HTTP attempt), `metadata.ingestion_runs` (per bronze run), `metadata.snapshot_registry` (per Gold snapshot), `gold.current_snapshot` (pointer).

Quick health check: latest pipeline row status + `ended_at` is recent + pointer `published_at` is recent. Credentials never appear in any of these.

## 4. Incident procedures

* **Preflight failed** — read the failed check names in `pipeline_task_runs.error` (e.g. `no_overlapping_run`, `silver_schema_compatible`). The run is closed `failed`; downstream never ran; nothing was written.
* **Partial ingestion** — status `partial`; some scopes errored. Checkpoints were NOT advanced for failed scopes; no vacancy-closure is inferred. Safe to re-run; the next run re-fetches only what is authorized.
* **Silver failure** — Gold was skipped; the previously published Gold snapshot keeps serving. Re-run after fixing the cause; Silver reprocessing is idempotent.
* **Gold validation failure** — registry row `failed`, pointer untouched, previous snapshot serves. Retry with the same `snapshot_id` (job parameter) after fixing the cause.
* **Interrupted run** — a `running` pipeline row older than 6h is auto-marked `interrupted` by the next preflight/finalization; it never blocks new runs indefinitely. If a run is genuinely still alive, do not start another in the same environment (preflight will block it).
* **Workload-level crash** (task shows "Workload failed, see run output") — get the task run output from the Jobs UI/API first: such crashes happen before observability recording. Known-fixed example: `__file__` is undefined under the serverless IPython exec wrapper — job scripts must treat `__file__` as optional.

## 5. External API authorization (Adzuna)

The Adzuna budget row is `active=false` with `daily_request_limit=0`; remaining allowance is UNKNOWN (free tier, personal/academic research; every call needs explicit user approval). To authorize a batch of test calls: (1) get explicit user approval and the number of calls; (2) UPDATE `skillsignal.metadata.api_request_budget` for adzuna (`active=true`, `daily_request_limit=<n>`, notes with approval reference); (3) run `daily_ingestion` with `allow_external_calls=true`; (4) restore `active=false` afterwards. All calls are logged in `query_manifests` (request context only — no credentials ever). Attribution: "The Adzuna API" + https://www.adzuna.com. **Purge-on-request procedure**: on a removal request, delete affected Bronze/Silver rows and Gold snapshots per the ToS termination clause (retention/cleanup is NOT automated — roadmap item F).

## 6. Remotive

Status `pending_tos_review` (full ToS page unread — user gate). Budget `4/day, active=false`, `payload_storage_allowed=false`. Do NOT enable; storage and historical analytics are not verified. Enabling requires: reading the full ToS, explicit user approval, then budget/policy updates before any `daily_ingestion` run.

## 7. Activating the schedule

The schedule is configured but **PAUSED**. Activation requires explicit user approval. Steps: (1) confirm both budget rows and policies reflect the intended authorization state; (2) `POST /api/2.1/jobs/update` with `{"job_id": 1101491943302956, "schedule": {"quartz_cron_expression": "0 0 3 * * ?", "timezone_id": "Asia/Tashkent", "pause_status": "UNPAUSED"}}`. `max_concurrent_runs=1` already prevents overlap at the job level, and preflight blocks overlapping pipeline runs in the same environment.

## 8. Test suites

All suites run against `skillsignal.test` only (zero external calls; production isolation is asserted inside each suite):

* `tests/test_bronze_ingestion.py` — MockAdapter lifecycle, failures/retries, idempotency, disabled-source and storage-policy enforcement.
* `tests/test_silver_processing.py` — Silver transformation + loader (8/8).
* `tests/test_gold_publication.py` — Gold publication semantics (7/7).
* `tests/test_orchestration.py` — Phase 8 task wrappers, modes, failure semantics, finalization, isolation (8/8).
* `tests/test_app_queries.py` — Phase 9 app query functions vs **prod Gold** (read-only SELECTs; 6/6). Needs a session with `streamlit` + `databricks-sql-connector` pip-installed; purge `sys.modules["databricks*"]` before importing `app/db.py` in a notebook session.

Run pattern (serverless session): insert `src/` and the repo root on `sys.path`, import the module, call `run_all(spark)`. Always use a FRESH execution session for orchestration code (module cache), and verify `spark.sql.session.timeZone` is UTC. After schema-contract changes, re-run `sql/09_pipeline_test_environment.sql` mirrors check and the relevant suite.

## 9. The SkillSignal app (Phase 9)

* **App**: `skill-signal-app` (Apps API id `1d7d64e1-b098-436a-a54e-a3655c969dcd`), private to the creator, URL https://skill-signal-app-7474652957591440.aws.databricksapps.com. Deployed SNAPSHOT from `app/` (deployment `01f1fe5831701ef4aaf13c71b102b553`); runs on Free Edition serverless app compute. Check state: `databricks apps get skill-signal-app --output JSON` (expect `app_status.state=RUNNING`, `compute_status.state=ACTIVE`).
* **Read-only by construction**: all app SQL is SELECT, pinned to one published `snapshot_id` per page refresh (pointer resolved once in `db.py`); SQL lives only in `app/queries.py`. The app makes zero external API calls.
* **Grants (APPLIED 2026-12-23, Phase 9.1 — user-authorized)**: the app's dedicated SP `app-nuzc0k skill-signal-app` (numeric SP id 74668736656363, SCIM-verified; grant target = UUID client id `1d7d64e1-b098-436a-a54e-a3655c969dcd`) holds EXACTLY 7 read-only grants: USE CATALOG on `skillsignal`, USE SCHEMA on `skillsignal.gold`, SELECT on the 5 gold `*_snap` tables + `current_snapshot` (table-level, not schema-wide), and CAN USE on warehouse `b1f137be511490e8` (applied via `PATCH /api/2.0/permissions/warehouses/<id>` — `GRANT … ON WAREHOUSE` is not parseable via spark.sql). No writes, no ownership, no other schemas. To revoke app access: remove the same 7 grants (UC via `REVOKE`, warehouse via the permissions API).
* **If every page shows “data unavailable”**: (1) check whether the grants were applied (`SHOW GRANTS ON SCHEMA skillsignal.gold`); (2) warehouse auto-resume state; (3) `gold.current_snapshot` must be non-empty; (4) `apps get` for app/compute state.
* **Redeploy after app code changes**: `databricks apps get skill-signal-app` first (compute must be ACTIVE, no pending deployment), then `databricks apps deploy skill-signal-app --source-code-path /Workspace/Users/bunyodyokubov3102@gmail.com/skill-signal/app --output JSON`. Re-run `tests/test_app_queries.py` before redeploying.
