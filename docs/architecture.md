# SkillSignal Architecture

Status: approved (Phase 4 corrections applied 2026-12-22). Infrastructure and Bronze ingestion implemented and validated; first real Adzuna smoke ingestion completed 2026-12-22 (50 records persisted, run recorded partial, no schedule active). Silver processing implemented, tested (8/8 isolated suite) and first real Bronze→Silver load completed 2026-12-22 (50/50 records to silver.job_postings, 45 skill rows, 0 quarantined). Gold serving layer implemented and tested (7/7 isolated suite) 2026-12-22; first production snapshot published from the 50 real Silver postings (snapshot_id 1797962817, all 12 validation checks passed, Silver→Gold reconciliation 9/9, retry exact no-op). Pipeline orchestration implemented and validated 2026-12-22: Lakeflow job 1101491943302956 created (schedule PAUSED), isolated orchestration suite 8/8, and a safe production reprocessing run verified end-to-end (zero external calls, exact Silver no-op, Gold skipped-unchanged — no new snapshot). Phase 9 (Databricks App MVP) started 2026-12-23 with user approval: platform assessment validated (Apps available under the Free Edition ≤3-app cap, Streamlit supported, starter warehouse reused, no paid resources) and the app architecture documented below before implementation. Phase 9 completed 2026-12-23: read-only Streamlit app `skill-signal-app` deployed and RUNNING; isolated query suite 6/6; Phase 9.1 acceptance (same day): least-privilege grants applied to the app service principal, all five pages end-to-end validated against published Gold data, security audit clean (see Phase 9 implementation status).

## Principles

1. **Bronze is schema-on-read.** Raw, source-faithful layer. No business schema, no flattening, renaming, normalizing or casting of source fields, no extracted `b_*` columns. Payloads preserved as `VARIANT` so new, missing or modified source fields need no migration. Only ingestion-level filtering (data-related roles) limits collection; retained payloads are never modified.
2. **Silver is the strict schema layer.** All business-level enforcement begins here: mapping, typing, cleansing, business keys, dedup, null handling, DQ/quarantine, SCD2, rule-based skills, salary standardization.
3. **Gold serves only published snapshots.** The app never sees partially processed data.

## Unity Catalog layout

```
skillsignal
├── bronze      # raw envelope tables, one per source (schema-on-read)
├── silver      # strict unified job_postings + history + job_skills
├── gold        # *_snap tables + current_snapshot + views
├── metadata    # config + run manifests + snapshot registry
└── quarantine  # invalid records with reason codes, never silently dropped
```

## Bronze technical envelope (defined schema; payload flexible)

| Column | Type | Notes |
| --- | --- | --- |
| run_id | STRING NOT NULL | logical ingestion run |
| source | STRING NOT NULL | 'adzuna' / 'remotive' |
| ingested_at | TIMESTAMP NOT NULL | fetch time |
| request_context | VARIANT NOT NULL | endpoint, country, role alias, page, params — credentials never included |
| payload | VARIANT NOT NULL | complete permitted job-record JSON, unmodified |
| payload_hash | STRING NOT NULL | sha256 of canonical JSON; gates versioning |

One table per source: `bronze.adzuna_jobs`, `bronze.remotive_jobs` (created 2026-12-22; adzuna_jobs holds 50 smoke-test records, remotive_jobs empty).

## Pipeline flow (daily Lakeflow Job, NOT yet active)

```
A. Ingest      budget-guarded (adzuna disabled; remotive disabled pending ToS)
               -> bronze append (changed hashes only) + query_manifests
B. Silver      MERGE (insert / observation-bump / SCD2-on-change),
               rule-based skills, DQ, quarantine
C. Gold build  new snapshot_id rows into *_snap tables (status: building)
D. Gate        counts vs Silver, no duplicate posting_key, freshness,
               quarantine-rate threshold
E. Publish     ONE atomic update of gold.current_snapshot (only if D passed)
F. Cleanup     drop snapshots older than 30 days
```

- Observation idempotency: retries of the same logical run must not double-count observations (deduped by run_id in Silver logic).
- Failure at any step leaves the previous published snapshot serving; the app shows `published_at`.
- App queries are pinned to a single published snapshot ID per page refresh.

## Schedule (agreed, not activated)

- Daily 03:00 Asia/Tashkent (UTC+5), quartz `0 0 3 * * ?`, timezone `Asia/Tashkent`.
- `max_concurrent_runs = 1` (overlaps rejected, not queued).
- Job-level retries: 2 with exponential backoff. Failure monitoring: email notification + freshness alert (26h without a successful run).

## Pipeline orchestration design (Phase 8, documented 2026-12-22 BEFORE implementation)

**Job**: `SkillSignal - Daily Market Intelligence` (Lakeflow Job; serverless job compute — Free Edition is serverless-only; account cap of 5 concurrent job tasks is respected: the DAG is sequential, at most one processing task runs at a time).

**Task graph** (Python script tasks, thin wrappers in `jobs/` — they parse parameters and call `src/orchestration/`; ZERO business logic duplication):

```
preflight_validation --success--> bronze_ingestion --success--> silver_processing --success--> gold_publication
        \                    \                    \
         \________________\________________\________________\ all_done
                                                          |
                                                          v
                                                   run_finalization
```
`run_finalization` depends on ALL four tasks with `all_done` outcomes — it executes even when an upstream task fails or is skipped (its own logic never throws: best-effort bookkeeping wrapped in try/except).

**Runtime parameters** (job-level, overridable per run; safe defaults):

| Parameter | Default | Notes |
| --- | --- | --- |
| environment | `prod` | `prod` / `test` |
| execution_mode | `reprocess_existing` | `dry_run` / `reprocess_existing` / `daily_ingestion` |
| sources | `adzuna,remotive` | comma-separated selection |
| processing_date | (empty = run date UTC) | informational reference date; adapters use source-relative windows |
| allow_external_calls | `false` | master gate for ALL external requests |
| snapshot_id | (empty = auto) | explicit Gold snapshot id for retry/repair |

`pipeline_run_id` is not a free parameter: each task receives `pipeline-{{job.run_id}}`, identical across all tasks of a run (consistent propagation). `dry_run` forces environment `test`; a mismatch fails preflight.

**Execution modes**:
- `dry_run` — isolated test fixtures via `MockAdapter`, `skillsignal.test` only, zero external calls, zero production writes. Synthetic data physically cannot reach production (env routing).
- `reprocess_existing` — production Bronze→Silver→Gold over EXISTING data, zero external calls. Bronze fetch is skipped (recorded), Silver reprocess is idempotent, Gold publishes only if Silver content changed.
- `daily_ingestion` — full workflow. External requests happen ONLY when: mode is `daily_ingestion` AND `allow_external_calls=true` AND the source is enabled AND its budget row is active AND storage policy allows. Currently both sources are disabled → equivalent to reprocess, with every skipped source recorded. An UNKNOWN API allowance is never treated as authorization.

**Preflight validation** (fails → downstream skipped → finalization records): catalog/schemas/tables exist; `silver.job_postings` columns match the code contract (`SILVER_COLUMNS`, no duplication); Gold tables vs test mirrors drift check; role/skill dictionaries non-empty; `api_request_budget` + `source_policies` configured for both sources; secret scope `skillsignal` keys exist (EXistence check only — values never read or logged); no overlapping production run (`metadata.pipeline_runs` status `running`; rows older than 6h are marked `interrupted` — interrupted-run handling); parameter validation.

**Failure semantics** (explicit, per failure class):

| Failure | Handling |
| --- | --- |
| API failure (retryable) | Adapter retries within the authorized fetch only; exhausted → scope error, run `partial`, checkpoint NOT advanced |
| Partial ingestion | Pipeline CONTINUES to Silver with the data received; run status `partial`; no vacancy-closure inference |
| Empty source response | Recorded, zero records; pipeline continues; checkpoints only advance on complete scopes |
| Schema incompatibility | Preflight fails the run before any write |
| Silver processing failure | Task fails → Gold skipped → previous published Gold snapshot keeps serving |
| Gold validation failure | Registry `failed`, pointer untouched, previous snapshot serves (proven GL-E) |
| Disabled/unauthorized source | Recorded skip, zero calls — never auto-retried without budget authorization |
| Interrupted pipeline run | Stale `running` rows (age > 6h) marked `interrupted` by the next preflight/finalization |

**No unnecessary Gold snapshots**: the Gold task compares current Silver content against the published snapshot (null-safe comparison over all Gold-served columns). Identical → publication skipped and recorded; empty Silver with an existing pointer → skip; empty Silver with NO pointer → explicit failure. Unchanged production reprocessing therefore creates no new snapshots or historical versions.

**Observability**: new `metadata.pipeline_runs` (one row per pipeline run: ids, mode, params, status, timestamps, task summary, metrics, error) + `metadata.pipeline_task_runs` (per task: status, timestamps, metrics, error) — schemas documented in data-contracts.md §11 BEFORE creation. Existing tables reused unchanged: `query_manifests`, `ingestion_runs`, `posting_observations`, `checkpoints`, `snapshot_registry`. Credentials are never written to any table, log, or metric.

**Schedule**: quartz `0 0 3 * * ?`, timezone `Asia/Tashkent`, once daily, `max_concurrent_runs=1` — configured with `pause_status=PAUSED` (Free Edition supports paused schedules). No activation without explicit user approval.

### Phase 8 implementation status (validated 2026-12-22)

- **Job created**: id `1101491943302956`, `SkillSignal - Daily Market Intelligence`, from `deploy/job_daily_market_intelligence.json` (kept in-repo for reuse/redeployment). Serverless environment `skillsignal-default` (environment_version 6, dependency `requests`); 5 `spark_python_task` wrappers in `jobs/` (zero business logic — they parse `sys.argv` KEY=VALUE and call `src/orchestration/`).
- **DAG semantics**: success chain via task-level `run_if: ALL_SUCCESS` (default); `run_finalization` has `run_if: ALL_DONE` with dependencies on all four tasks (Jobs API learning: `depends_on[].outcome` is only valid for if/else condition tasks — run-if is the task-level `run_if` field).
- **Isolated orchestration suite** `tests/test_orchestration.py` 8/8: e2e dry_run success with full pipeline/task evidence (all manifests mock=true), disabled-source + inactive-budget handling (recorded skips, never authorization), partial ingestion (failed scope leaves no checkpoint, run closes `partial`), upstream failure (chain skipped, finalization still records everything), Gold publication failure (pointer + previous snapshot rows keep serving), retry idempotency (no new history rows, `skipped_unchanged` on repeat Gold attempt), overlapping-run prevention (active run blocks, stale >6h marked `interrupted`), production isolation.
- **Production reprocessing RunNow** (job run 607851715439060, `reprocess_existing`, prod): all 5 tasks succeeded; `pipeline_runs`/`pipeline_task_runs` recorded; Bronze `no_fetch` (zero external calls, `api_calls_used=0`); Silver exact no-op (new 0 / changed 0 / history 0); Gold `skipped_unchanged` (pointer 1797962817 preserved, no new snapshot or registry row); all 16 production row counts and the Silver checksum identical before/after.
- **Incident (fixed)**: the first RunNow (713510491628859) failed at workload level — serverless job tasks execute scripts through an IPython `exec` wrapper where `__file__` is NOT defined, so `_repo_root()` raised NameError before any recording. Fixed in all 5 job scripts (`globals().get("__file__")` optional, canonical workspace fallback always present) and verified by compiling + exec-ing each script without `__file__`. The incident also provided live evidence of the failure semantics: bronze/silver/gold were skipped (`UPSTREAM_FAILED`), and finalization still executed via `ALL_DONE` (it crashed on the same bug pre-recording — after the fix it cannot). Lesson recorded: module-level crashes precede observability recording; the Jobs UI run history is the outermost evidence layer.

## SkillSignal App architecture (Phase 9, documented 2026-12-23 BEFORE implementation)

**Platform assessment (validated 2026-12-23)**: Databricks Apps is available in this Free Edition workspace (Apps API reachable; 0 existing apps against the ≤3-app cap; apps run on included serverless compute — no paid resources, no workspace upgrade). Streamlit is an officially supported Apps framework (documented start `command: ['streamlit', 'run', 'app.py']`; dependencies `databricks-sdk` + `databricks-sql-connector` + `streamlit` + `pandas`) and is chosen for the MVP: least code for five read-only analytics pages, native filter/pagination widgets, native charts (Vega-Lite based, no extra dependencies), and Databricks-native authentication via the SDK. The existing starter SQL warehouse `b1f137be511490e8` (Serverless Starter Warehouse, PRO serverless, 2X-Small, auto-resume, auto-stop 10 min) is reused — no new compute. Gold contract verified 2026-12-23: 4 `*_snap` tables + 7 consumption views + one-row `current_snapshot` pointer; published snapshot 1797962817, registry status `published`, silver_rows 50. Adzuna licensing permits private, non-commercial research display with attribution (Phase 2 ToS review; source policy `active_research`).

**App identity, authentication, least privilege**:

- Databricks Apps automatically creates a dedicated service principal per app (app authorization). The app authenticates through Databricks-native OAuth: `databricks.sdk.core.Config()` picks up runtime-injected credentials and the SQL connector uses `credentials_provider=lambda: cfg.authenticate`. No tokens, secrets, or connection strings appear in code, configuration, or the repo.
- Grants to the app's service principal, and nothing else: `USE CATALOG skillsignal`; `USE SCHEMA` + `SELECT` on schema `skillsignal.gold` ONLY; `CAN_USE` on warehouse `b1f137be511490e8`. No access to bronze, silver, metadata, quarantine or test — read-only is enforced at Unity Catalog, not merely in code.
- The app stays private: only the deploying user can view or run it (no public exposure, no public URL sharing).

**Snapshot consistency (binding rule for every app query)**:

1. `db.py` resolves the published snapshot ONCE per Streamlit run: `SELECT snapshot_id, published_at, built_at, silver_rows FROM skillsignal.gold.current_snapshot`.
2. That exact `snapshot_id` is passed as a bound parameter into EVERY analytical query of that refresh. Analytical queries hit the `*_snap` tables with an explicit `snapshot_id` predicate — NOT the consumption views (which independently resolve the pointer; views remain for ad-hoc SQL use).
3. Every cache key includes the resolved `snapshot_id` plus all filter parameters (short-TTL `st.cache_data`) — a new snapshot invalidates the cache naturally, and cache can never mix data across snapshots.
4. The pointer only ever references validated, published snapshots (Phase 7/8 gate, proven by GL-E and OR-E), so a failed pipeline run leaves the app serving the previous published snapshot with its `published_at` displayed.

**Modular structure** (repo `app/`):

```
app/
├── app.py            # Streamlit entry: branding, sidebar navigation, page dispatch
├── app.yaml          # command: ['streamlit', 'run', 'app.py']
├── requirements.txt  # streamlit, databricks-sdk, databricks-sql-connector, pandas
├── config.py         # warehouse ids, UC names, labels, theme colors, page registry
├── db.py             # connection (SDK Config + SQL connector), run_query, snapshot resolution
├── queries.py        # ALL SQL text — parameterized; zero SQL in UI code
├── formatting.py     # dates/numbers/labels, unknown-value display, attribution string
└── pages/
    ├── market_overview.py
    ├── job_explorer.py
    ├── skill_intelligence.py
    ├── salary_intelligence.py
    └── coverage_methodology.py
tests/test_app_queries.py  # read-only validation of query functions against prod Gold
```

**Pages** (all metrics computed from the published Gold snapshot — zero hardcoded analytical values):

1. **Market Overview** — observed postings, distinct companies, publication trend, country/role/seniority/work-mode distributions, top skills, data freshness, skill extraction coverage; explicit framing that these are observed postings, not confirmed active vacancies.
2. **Job Explorer** — search + filters (country, city, title/role, company, seniority, work mode, employment type, skills, posted date, salary classification, source); server-side paginated listing (parameterized LIMIT/OFFSET); original job links with required source attribution.
3. **Skill Intelligence** — demand rankings, distinct posting counts, demand percentages, co-occurrence, extraction coverage, country/role comparisons where data is sufficient; fixed limitation notice: truncated source descriptions may omit required skills — missing skill matches are not evidence of absent requirements.
4. **Salary Intelligence** — disclosed/predicted/unknown counts, coverage, excluded-from-stats count; benchmarks remain explicitly UNAVAILABLE until currency and period are verified (informative unavailable state, no fabricated statistics).
5. **Data Coverage & Methodology** — source coverage, observation/publication windows, data freshness, current published snapshot id, sample size, the one-query-page partial-ingestion limitation, metric definitions, source attribution, known data-quality limitations; explicitly explains the dataset is 50 observed UK postings from one Adzuna query page.

**Performance & security**: a small number of aggregate queries per page (never one per widget), all results cached with snapshot+filter keys; pagination is server-side; the full dataset is never loaded into application memory (aggregates + bounded pages only); all SQL is parameterized (`:name` binding — no string interpolation of user input); warehouse failures render a friendly error state with sanitized messages (no connection details surfaced); zero external API calls from the app; loading/empty/error states on every page; accessible typography and a color-blind-safe palette.

**Testing & deployment**: `tests/test_app_queries.py` (read-only, against prod Gold) validates metric accuracy vs Gold, filters, pagination, empty-result handling, snapshot pinning, salary-benchmark unavailability, attribution, and that only SELECT statements are issued. Deployment: app resource `skill-signal-app` (lowercase, hyphenated), source from `app/`, deployed via `apps deploy` only when compute is ACTIVE; kept private. If any step is blocked by the Free Edition, the exact blocker is documented — no paid workarounds.

### Phase 9 implementation status (validated 2026-12-23)

- **App resource created**: `skill-signal-app` via the Apps API — app id `1d7d64e1-b098-436a-a54e-a3655c969dcd`, dedicated auto-provisioned service principal `app-nuzc0k skill-signal-app` (SP id 74668736656363), private URL https://skill-signal-app-7474652957591440.aws.databricksapps.com.
- **Deployed**: SNAPSHOT deploy from `/Workspace/Users/bunyodyokubov3102@gmail.com/skill-signal/app` — deployment `01f1fe5831701ef4aaf13c71b102b553`, scan findings 0, traffic switched SUCCEEDED. `apps get` verified `app_status RUNNING` (1 instance) on Free Edition serverless app compute — no paid resources used or required.
- **Source**: 13 modular files as designed (entry + config + db + queries + formatting + app.yaml + requirements + 5 page modules + pages/__init__); the UI contains zero SQL — every statement lives in `app/queries.py`, parameterized and snapshot-pinned.
- **Validation suite** `tests/test_app_queries.py` **6/6 PASS** against prod Gold (read-only): APP-A query integrity/read-only (SELECT-only regex, whitelists reject unknown columns, all tables under `skillsignal.gold.`, attribution contract); APP-B metric accuracy (coverage totals reconcile with registry `row_counts` and the pointer's silver_rows: 50; companies 40; salary typing 26/24/0; all 6 distributions sum to 50; known facts lead=2, remote=7, gb=50, adzuna=50; skill ranking sql=10/python=9/azure=7; outlier excluded 1; verified salary groups 0 → benchmarks stay unavailable); APP-C filters, search, date bounds and 4-page pagination (full disjoint coverage of all 50 rows, every row carries posting_url); APP-D empty results and ghost snapshot 0 → zero data anywhere; APP-E snapshot consistency (pointer resolved once, published status, trend/country totals agree); APP-F the real `db.py` path over the SQL warehouse (named-param binding, credential-safe `AppDataUnavailable`, cache-repeat consistency).
- **Real defects the suite caught and fixed**: (1) two non-f-string lines in `queries.py` left literal `{col}` in the SQL of `explorer_filter_options` and `skills_by_dimension`; (2) `SELECT DISTINCT x AS value … ORDER BY x` fails Spark resolution — option builders now `ORDER BY value`; (3) `st.cache_data(ttl_seconds=…)` is removed in the current Streamlit — `db.py` uses `ttl=`; (4) Gold `country_code` is uppercase `GB` (display + tests adjusted).
- **Grants APPLIED (Phase 9.1, 2026-12-23, explicit user authorization)**: granted to the SP's UUID client id `1d7d64e1-b098-436a-a54e-a3655c969dcd` (the SP display name is rejected by UC grants with `PRINCIPAL_DOES_NOT_EXIST`; the SP's numeric id 74668736656363 was verified via SCIM — it is distinct from the app/UUID id): `USE CATALOG skillsignal`; `USE SCHEMA skillsignal.gold`; `SELECT` on exactly the five gold tables the app queries (`job_explorer_snap`, `role_daily_metrics_snap`, `skill_daily_metrics_snap`, `source_coverage_snap`, `current_snapshot` — table-level, not schema-wide; the app uses no views); `CAN USE` on warehouse `b1f137be511490e8` via the permissions API (`GRANT … ON WAREHOUSE` is not parseable via spark.sql in this session). Full audit over every securable (catalog, all 6 schemas, all 5 gold tables, warehouse ACL): the SP holds exactly 7 grants — nothing else, no writes, no ownership, no Bronze/Silver/metadata/quarantine/test access.
- **Phase 9.1 end-to-end acceptance (2026-12-23)**: all five pages rendered through the app's own `db.py` data path against the resolved snapshot 1797962817 (resolved once; silver_rows 50) — Market Overview, Job Explorer, Skill Intelligence, Salary Intelligence, Coverage & Methodology. Data assertions: 50 observed postings, 40 distinct companies, 24 postings with skills (48% coverage), 26 disclosed + 24 predicted salaries (0 unknown), benchmarks correctly UNAVAILABLE (0 verified currency/period groups, 1 SALARY_OUTLIER excluded), skill ranking sql 10 / python 9 / azure 7 (top-3 order verified), co-occurrence python+sql 5, trend sums to 50, explorer filters exact (lead 2, remote 7, skill sql 10, GB+data_engineer 50, disclosed 26, search 'engineer' 50, no-match 0), 4 pages cover all 50 rows disjointly with posting_url on every row, attribution 'The Adzuna API' + https://www.adzuna.com present. Snapshot consistency: one resolved snapshot_id bound into every query of the run (APP-E + live run). Security: unauthenticated GET on the app URL returns 302 to the workspace OAuth authorize endpoint with zero app data (private); failing queries raise only the sanitized `AppDataUnavailable` ("Query failed (…)") with no host/credential detail. App compute had auto-stopped (Free Edition) and was restarted via `apps start` — RUNNING again.

## Licensing status (drives api_request_budget and source_policies)

- **Adzuna**: free tier covers personal/academic research with attribution (ToS fetched 2026-12-22). Budget seeded `0, active=false` — 25 test calls pending activation; every call needs explicit user approval. Termination clause requires data removal; purge procedure part of the runbook.
- **Remotive**: embedded legal notice permits display with attribution + their URLs, forbids aggregator submission, advises max 4 GETs/day. Persistent storage + historical analytics **not verified** — full ToS page unread (fetch blocked by user gate). Seeded `4, active=false`, `payload_storage_allowed=false`, status `pending_tos_review`.

## Phase roadmap

1. ✅ Phase 1–2: repo inspection, capability check, API validation
2. ✅ Phase 3: data contract + schema design (revised, approved)
3. ✅ Phase 4: catalog/schemas/metadata infrastructure (this commit)
4. ✅ Bronze ingestion: adapters (Adzuna/Remotive/Mock), envelope tables, runner with hash versioning + idempotent observation tracking, manifests, and an offline dry-run test suite DONE (2026-12-22, `src/ingestion/`, `tests/`, isolated `skillsignal.test` schema). Real API smoke ingestion completed 2026-12-22; scheduled job not created.
5. ✅ Silver pipeline (strict schema, skills, DQ, SCD2) DONE (2026-12-22): `sql/04_silver_tables.sql` + `05_silver_test_environment.sql` (silver.job_postings 45 cols, job_postings_history 48, job_skills 7, quarantine.job_postings 9 + full test mirrors), `src/transformations/` (silver_transform.py: VARIANT extraction, normalization, role/seniority/work-mode/employment classification, salary typing with assumed currency/period flags, DQ keep-flags, quarantine priority chain; silver_loader.py: idempotent MERGE, guarded SCD2 history, recomputed observations, skills delete+insert), isolated suite `tests/test_silver_processing.py` 8/8. First real load: 50/50 bronze→silver, 0 quarantined, retry re-run exact no-op. Known rule limits documented in data-contracts.md §3.1.
6. ✅ Gold snapshot build + validation gate + publish DONE (2026-12-22): `sql/06_gold_tables.sql` + `sql/07_gold_test_environment.sql` (gold.job_explorer_snap 29 cols, role_daily_metrics_snap 9, skill_daily_metrics_snap 8, source_coverage_snap 16, one-row current_snapshot pointer + 7 consumption views incl. market overview, salary benchmarks (verified groups only) and skill co-occurrence; full test mirrors). `src/gold/` (builder.py: 4 idempotent `INSERT … REPLACE WHERE snapshot_id` datasets; publisher.py: register→build→12-check validation gate→atomic `INSERT OVERWRITE` pointer→registry checks/row_counts VARIANT; GoldPublicationFailed). Isolated suite `tests/test_gold_publication.py` 7/7 (publication, accuracy crosscheck, retry no-op, supersede + verified-group benchmarks + outlier exclusion, forced failure keeps previous snapshot serving, empty Silver, schema/prod isolation). First prod snapshot 1797962817 published 2026-12-22 18:07 UTC: explorer 50, role 25, skill 33, coverage 1 rows; reconciliation 9/9; retry exact no-op; salary benchmarks explicitly unavailable (0 verified currency/period groups). Snapshot retention/cleanup NOT activated (roadmap item F deferred).
7. ✅ First real Adzuna run (smoke test 2026-12-22): attempt 1 failed at the manifest write (column-name bug `request_context` vs contract `request_params`), fixed and re-validated (6/6 mock suite). Recovery run r2 succeeded: HTTP 200, 50 of 1,337 postings (page 1, 7-day lookback, gb "data engineer") persisted to Bronze — all 50 payload hashes recompute exactly, no duplicates, credentials absent from all persisted text; run recorded **partial** (single page of a multi-page scope, checkpoint NOT advanced); budget restored disabled. Adzuna allowance remaining is unknown — no unverified claims; further calls need explicit approval. Full pagination and recurring runs still pending approval.
8. ✅ Pipeline orchestration (Phase 8) DONE (2026-12-22): `sql/08_pipeline_tables.sql` + `sql/09_pipeline_test_environment.sql` (`metadata.pipeline_runs` 13 cols + `pipeline_task_runs` 8 cols + mirrors, schemas documented in data-contracts.md §11 before creation), `src/orchestration/` (common.py: PipelineParams parsing strict/lenient, pipeline/task run bookkeeping, stale-run marking; preflight.py: 8 fail-closed checks; tasks.py: thin task wrappers reusing ingestion/Silver/Gold modules, three execution modes, gold skip-if-unchanged, never-throwing finalization), 5 job wrappers in `jobs/`, deploy JSON, Lakeflow job 1101491943302956 with PAUSED schedule. Orchestration suite 8/8; production reprocessing RunNow verified (zero external calls, Silver exact no-op, no new snapshot, full observability rows). One workload-level incident found and fixed (undefined `__file__` under the serverless job exec wrapper). See "Phase 8 implementation status" above.
9. ✅ Databricks App MVP (Phase 9 — completed 2026-12-23 with user approval): read-only, private Streamlit app `skill-signal-app` deployed & RUNNING over the published Gold snapshot (Free Edition, no paid resources); query suite 6/6; Phase 9.1 acceptance complete — least-privilege grants applied and audited (exactly 7 read-only grants), all five pages end-to-end validated with real Gold data, privacy + sanitized-error security checks passed. See "Phase 9 implementation status" above.
10. ⬜ Later: Remotive enablement (ToS), NLP skills, cross-source dedup review, forecasting, CI/CD
