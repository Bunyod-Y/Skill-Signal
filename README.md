# SkillSignal 📡

**Read the data job market.**

SkillSignal is a data career intelligence platform built end-to-end on Databricks: it ingests real data-engineering job postings from public job APIs, processes them through a governed Bronze → Silver → Gold medallion pipeline, publishes validated analytical snapshots, and serves them through a private, read-only Streamlit app — with API budgets, source licensing gates, and least-privilege access enforced at every layer.

It is designed as a portfolio-grade reference implementation of a production data platform on the Databricks Free Edition: every layer (catalog, pipelines, orchestration, serving app) is real, tested, and documented.

## Business use cases

* **Job seekers & career switchers** — see which skills, roles, seniorities and work modes the market actually asks for, from observed postings rather than anecdotes.
* **Recruiters & talent teams** — track demand for data skills over time through daily metrics and publication trends.
* **Compensation research** — analyze disclosed vs predicted salaries with an explicit availability gate: benchmarks are only published when currency and period are verified, never assumed.
* **Data platform engineering** — a reference architecture for governed ingestion: API request budgets, source licensing policies, SCD Type 2 history, snapshot-published serving, and an app that cannot show unvalidated data.

## Architecture

```
                        ┌──────────────────────────────────────────────────┐
                        │           Databricks (Free Edition)               │
                        │                                                  │
  Adzuna API ──budget──►│  BRONZE            SILVER           GOLD          │
  & license-gated       │  adzuna_jobs  ──►  job_postings  ──► *_snap tables │
  (zero calls unless    │  raw payload      job_postings_     (snapshot-     │
   explicitly approved) │  envelopes with  history (SCD 2)   scoped)       │
                        │  SHA-256 hash     job_skills       current_       │
                        │  versioning       quarantine       snapshot (1-    │
                        │                   (DQ flags)        row pointer)   │
                        │                                                  │
                        │  metadata schema: api_request_budget,             │
                        │  source_policies, query_manifests, checkpoints,    │
                        │  ingestion_runs, snapshot_registry,               │
                        │  pipeline_runs / pipeline_task_runs                │
                        │                                                  │
                        │  Lakeflow job: preflight → bronze → silver →       │
                        │  gold → finalization (schedule PAUSED)            │
                        │                                                  │
                        │  Databricks App "skill-signal-app": read-only      │
                        │  Streamlit (5 pages) ◄─ 7 least-privilege grants    │
                        └──────────────────────────────────────────────────┘
```

The app never queries Bronze or Silver, never issues anything but SELECT, and is pinned to one published `snapshot_id` per page refresh: a failed pipeline run cannot break the app — the last validated snapshot keeps serving.

## Technology stack

* **Platform**: Databricks Free Edition — Unity Catalog, serverless compute, serverless SQL warehouse, Lakeflow Jobs, Databricks Apps.
* **Storage**: Delta Lake tables in Unity Catalog schemas `bronze`, `silver`, `gold`, `metadata`, `quarantine` (catalog `skillsignal`), plus an isolated `test` schema for the suites.
* **Pipeline**: PySpark (serverless) — adapters, budget guard, runners, MERGE-based loaders, snapshot builder/publisher.
* **Orchestration**: Lakeflow job with five `spark_python_task` task scripts and a paused cron schedule (`deploy/job_daily_market_intelligence.json`).
* **App**: Streamlit + `databricks-sql-connector` + `databricks-sdk` (workspace-OAuth, runtime-injected credentials), deployed as a Databricks App.
* **SQL**: DDL (9 versioned scripts in `sql/`), MERGE upserts, `INSERT … REPLACE WHERE` snapshot builds.
* **Testing**: pytest-style suites executed against the isolated `skillsignal.test` schema (31 checks) plus a read-only app query suite against Gold (6 groups).

## Repository structure

```
sql/                    01–09: infrastructure, bronze/silver/gold/pipeline tables + test mirrors
src/ingestion/          adapters (Adzuna/Remotive/Mock), budget guard, hash versioning, runner, monitoring
src/transformations/    Silver normalization/classification/DQ rules + idempotent MERGE loader
src/gold/               snapshot builder + 12-check validation gate + atomic pointer publisher
src/orchestration/      preflight (fail-closed), task wrappers, run bookkeeping
jobs/                   5 thin Lakeflow job task scripts (sys.argv KEY=VALUE parameters)
deploy/                 job definition JSON (tasks, paused schedule, env deps)
app/                    Streamlit read-only app: app.py, config, db, queries, formatting, pages/
tests/                  fixtures + 5 isolated suites (bronze, silver, gold, orchestration, app queries)
docs/                   architecture.md, data-contracts.md, runbook.md, RELEASE_NOTES.md
```

## The medallion layers

* **Bronze — immutable raw evidence.** Every fetched payload is stored once as a canonical-JSON envelope (`run_id`, source, request context, payload, SHA-256 payload hash) in `bronze.adzuna_jobs` / `remotive_jobs`. The request context is credential-free by contract; re-analysis never needs another API call.
* **Silver — normalized, typed, quality-flagged.** 45-column `silver.job_postings` with role/seniority/work-mode/employment classification, salary typing (disclosed/predicted/unknown) with `currency_assumed` / `period_assumed` flags, and DQ keep-flags. Records that fail hard rules land in `quarantine.job_postings` with a priority chain instead of being silently dropped. Skills are extracted to `silver.job_skills`.
* **Gold — snapshot-published serving tables.** Five snapshot-scoped tables (`job_explorer_snap`, `role_daily_metrics_snap`, `skill_daily_metrics_snap`, `source_coverage_snap`) plus the one-row `current_snapshot` pointer. A snapshot is built, passes a 12-check validation gate (row-count reconciliation vs the registry and Silver, per-dataset checks), and only then is the pointer atomically swapped — the publication gate. The pointer only ever references a validated, published snapshot.

## Incremental processing & SCD Type 2

* **Bronze deduplication by content hash**: a posting is re-stored only when its canonical-JSON SHA-256 differs from the latest stored version of the same identity (`adzuna:{country}:{id}` / `remotive:{id}`); unchanged postings produce exactly one lightweight observation row per run. Retried runs with the same logical `run_id` are exact no-ops (verified in production). Checkpoints advance per scope only after every page of that scope succeeded.
* **Silver upserts + SCD Type 2**: `MERGE` into `job_postings` keyed on `posting_key`; changed rows are closed in `job_postings_history` (`valid_from`/`valid_to`) so full change history is preserved while the main table always shows current truth. Skills are rebuilt per posting with delete+insert.
* **Gold snapshot replacement**: datasets are written with `INSERT … REPLACE WHERE snapshot_id = …`; superseding a snapshot never mutates a served one, and a failed publication leaves the previous pointer serving.

## Pipeline orchestration

A Lakeflow job (`SkillSignal - Daily Market Intelligence`, id 1101491943302956) chains five tasks: `preflight_validation` (fail-closed checks: catalog/schemas/tables, contracts, source config, secret existence — values never read — dictionaries, no overlapping runs) → `bronze_ingestion` → `silver_processing` → `gold_publication` (skipped if Silver is unchanged) → `run_finalization` (ALL_DONE: closes the run row, rolls up metrics including `api_calls_used`, backfills skipped tasks, marks stale runs, never raises). Three execution modes (`dry_run`, `reprocess_existing`, `allow_external`); every run is observable in `metadata.pipeline_runs` / `pipeline_task_runs`. The schedule is PAUSED; both API sources are disabled.

## Application features

A private Databricks App (Streamlit) with five pages, all read-only and snapshot-pinned:

* **Market Overview** — KPIs (postings, companies, skills coverage, salary disclosure), publication trend, distributions, top skills.
* **Job Explorer** — 12 filters (search, country, seniority, work mode, salary type, skill, date bounds, …) with pagination and original-source links.
* **Skill Intelligence** — ranking by demand, demand share, co-occurrence pairs, per-dimension comparisons with insufficient-data states.
* **Salary Intelligence** — typing breakdowns, assumption disclosure, and benchmarks that stay explicitly unavailable until verified currency/period groups exist (never fabricated from assumed values).
* **Data Coverage & Methodology** — sample disclosure, known-limitation counts (data-driven), metric definitions, attribution.

Errors are sanitized end-to-end (no hosts/tokens in the UI), results are cached per `(sql, params)` including the snapshot id, and the app makes zero external API calls.

## Testing & data quality

* `tests/test_bronze_ingestion.py` — 6/6: adapters, budget gating, hash versioning, idempotent retries, checkpoints.
* `tests/test_silver_processing.py` — 8/8: classification, salary typing, DQ flags, quarantine priority, SCD2, idempotent MERGE.
* `tests/test_gold_publication.py` — 7/7: publication gate, reconciliation, supersede, verified-group benchmarks, failure keeps previous snapshot, empty-Silver.
* `tests/test_orchestration.py` — 8/8: preflight fail-closed, modes, bookkeeping, gold skip-if-unchanged, finalization.
* `tests/test_app_queries.py` — 6 groups: query integrity & SELECT-only, metric accuracy vs Gold, filters/pagination, empty/ghost-snapshot handling, snapshot consistency, real connector path.

All suites run against the fully isolated `skillsignal.test` schema (synthetic fixtures only — no credentials, no network). Data quality in production is enforced by the DQ keep-flag system, the quarantine chain, the 12-check publication gate, and Silver→Gold reconciliation (9/9 on the published snapshot).

## Security & governance

* **Secrets**: Adzuna credentials live only in the Databricks secret scope `skillsignal`; code reads them through a lazy provider invoked only for real authenticated requests — they never appear in request contexts, manifests, logs, or the repository.
* **External calls**: zero by default. `metadata.api_request_budget` (active=false) and `source_policies` gate every request; retries consume budget; `allow_external_calls=false` in both environments; the deployed job made 0 API calls in production reprocessing.
* **App access**: the app's dedicated service principal holds exactly 7 read-only grants (USE catalog/schema, SELECT on 5 gold tables, CAN USE warehouse) — no writes, no ownership, no Bronze/Silver access; the app is private (unauthenticated requests get an OAuth redirect) and all its SQL is SELECT against Gold only.
* **Governance**: Unity Catalog schemas, documented data contracts (`docs/data-contracts.md`), source licensing status tracked in `source_policies` with attribution requirements enforced in the app and docs.

## Known limitations (MVP)

* The published sample is small and narrow: 50 postings from one authorized Adzuna query page, GB, data-engineer scope, 2026-12-22. It demonstrates the pipeline, not the market.
* Both API sources are disabled and the daily schedule is paused pending explicit approval; remaining Adzuna allowance is unknown.
* Remotive ingestion is implemented but pending a full ToS review before any use.
* Salary benchmarks are unavailable by design: all observed salaries are GBP/annual with assumed currency/period (0 verified groups).
* Classification rates for seniority/work mode/employment are high in "unknown" for this sample; the app discloses these rates.
* Snapshot retention/cleanup is not automated yet (roadmap item F).

## Setup & deployment

1. **Infrastructure** — run the `sql/01`–`09` scripts in order on a Unity Catalog-enabled workspace (or recreate the catalog `skillsignal`); each script is idempotent and paired with a test-environment mirror.
2. **Secrets** — create the `skillsignal` secret scope with `adzuna_app_id` / `adzuna_app_key` (never commit them).
3. **Configuration** — seed `metadata.api_request_budget` (sources inactive), `source_policies`, `role_aliases`, and dictionaries as per `docs/data-contracts.md`.
4. **Tests** — run the five suites against the `test` schema (`docs/runbook.md` §8 has the exact runner instructions).
5. **Job** — create the Lakeflow job from `deploy/job_daily_market_intelligence.json`; keep the schedule paused until external calls are approved.
6. **App** — `databricks apps deploy skill-signal-app --source-code-path .../app`, then apply the least-privilege grants exactly as documented in `docs/runbook.md` §9 (grant to the app's UUID client id, not its display name).

Operational details, incident procedures, triage, and API authorization gates are in the runbook.

## Data sourcing & attribution

* **Adzuna** — free tier, personal/academic research use, attribution required; attributed in the app and docs. Terms reviewed 2026-12-22.
* **Remotive** — implemented but disabled pending full ToS review.
* No raw API payloads, credentials, or test output data are stored in this repository — all data lives in Unity Catalog tables.

## Status

* All nine development phases complete; app acceptance-tested (Phase 9.1, 2026-12-23).
* Release candidate: **v0.1.0-mvp** — see `docs/RELEASE_NOTES.md`.
* Read-only app running (private): https://skill-signal-app-7474652957591440.aws.databricksapps.com

## Documentation

* `docs/architecture.md` — end-to-end design, per-phase implementation status, roadmap.
* `docs/data-contracts.md` — table contracts for every schema (incl. §11 pipeline tables).
* `docs/runbook.md` — operations: pipeline runs, evidence, incidents, API authorization, the app (§9).
* `docs/RELEASE_NOTES.md` — v0.1.0-mvp release notes.
