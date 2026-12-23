# SkillSignal Data Contracts

Status: approved 2026-12-22 (Phase 4 corrections applied). Bronze is schema-on-read; Silver is the first strict-schema layer.

## 1. Bronze contract (per source table: adzuna_jobs, remotive_jobs)

**Technical envelope (typed, stable):**

| Column | Type | Constraint |
| --- | --- | --- |
| run_id | STRING | NOT NULL |
| source | STRING | NOT NULL |
| ingested_at | TIMESTAMP | NOT NULL |
| request_context | VARIANT | NOT NULL (endpoint, country, role alias, page, params — no credentials) |
| payload | VARIANT | NOT NULL (complete permitted job-record JSON, never modified) |
| payload_hash | STRING | NOT NULL (sha256 canonical JSON) |

Rules:
- No business columns, no flattening/renaming/casting, no `b_*` extractions.
- Append-only; a row is appended only when its hash differs from the latest stored hash for the same business key (business key = adzuna: `source+country-endpoint+payload.id`; remotive: `source+payload.id`). Country endpoint included in the Adzuna business key unless global ID uniqueness is verified.
- Source field additions/removals require zero Bronze migration (VARIANT).
- Ingestion-level filtering only (data-related roles); retained payloads are untouched.
- Retention: keep versions while research use continues (see `metadata.source_policies`); unresolved deletion policies are NOT applied yet.

## 2. Source field dictionaries

### Adzuna (verified by live authenticated calls 2026-12-22)
Per-job: `id` STRING unique per country feed; `title` STRING; `description` STRING(HTML, nullability unprofiled); `company.display_name`; `location.display_name` + `location.area[]`; `category.tag/.label`; `created` ISO-8601; `redirect_url` (attribution duty); `salary_min/max` DECIMAL nullable; `salary_is_predicted` 0/1; `adref`. Top-level: `count`, `mean`. Pagination `/search/{page}`, `results_per_page <= 50`.
**Observed in persisted smoke payloads (2026-12-22, 50 records):** additionally `contract_time`, `contract_type` (STRING, nullable), `latitude`/`longitude` (number, nullable), `__CLASS__` (opaque source tag) — VARIANT schema-on-read needed no migration for these. Caveats for Silver typing: `salary_is_predicted` arrives as JSON *string* `"0"`/`"1"`; `salary_min/max` arrive as JSON numbers (int or float).
**Phase 6 profiling of all 50 records (2026-12-22, read-only):** `description` in search results is TRUNCATED at ~500 characters and is plain text (no HTML observed) — full text exists only on the redirect page, so title+description skill matching covers a bounded excerpt. `contract_time` null 19/50 (else `full_time`); `contract_type` null 27/50 (else `contract` 13 / `permanent` 10). `salary_min` can be **0** (unknown-lower-bound sentinel; one record) — treated as `SALARY_OUTLIER`, never quarantined alone. `location.display_name` may be country-only (`UK` ×12 of 50) → city unresolvable → `LOCATION_VAGUE`; finer areas live in `location.area[]` (lengths 1–6, always present). `latitude`/`longitude` present 28/50. `__CLASS__` constant `Adzuna::API::Response::Job`; `category.tag` `it-jobs` 49 / `engineering-jobs` 1. Titles, `company.display_name`, `redirect_url`, `created` (strict ISO-8601Z) present 50/50.
**Unverified assumptions (flagged in Silver):** currency = local currency of the country endpoint; salary period = annual.

### Remotive (structure verified; licensing partially verified)
Per-job: `id` INT unique; `url`; `title`; `company_name`; `category`; `tags[]`; `job_type`; `candidate_required_location` (free text); `salary` STRING frequently empty; `publication_date` ISO-8601; `description` HTML. **Unverified:** pagination semantics beyond `limit`; salary-string parsing. Legal notice: display + attribution + their URLs OK; ≤4 GETs/day; persistent storage/historical analytics unverified (ToS unread).

## 3. Silver contract (strict)

Primary business key: `posting_key` — `adzuna:{country}:{id}` | `remotive:{id}`.

- **Mapping/typing**: source-to-target mapping with explicit casts; nulls preserved (never coerced to placeholders).
- **Classification**: `canonical_role` from `metadata.role_aliases` (+ `role_match_method`, `classification_confidence`); unmatched kept and tracked, never dropped.
- **Location**: `country_code`, `city`, `location_area[]`, `location_raw` (Remotive free text kept).
- **Work mode / seniority**: derived from title/description regex with confidence; `unknown` allowed.
- **Skills**: rule-based extraction from `metadata.skill_dictionary` (word-boundary regexes on title+description, case-insensitive) → `skills` array + exploded `silver.job_skills`. NLP later.
- **Observation (idempotent)**: MERGE updates `last_seen_at`, `last_observed_run_id`, `observation_count` for unchanged payloads; the same logical run_id never increments a posting's observation count twice. Changed payload hash → SCD2 row closed + new version (`silver.job_postings_history`).
- **Status**: `source_status` ∈ {`observed`, `not_seen_in_window`} — factual only. Never `active`/`closed`; observed postings ≠ confirmed vacancies.
- **Salary**: raw `salary_min/max` preserved; `salary_currency` (+`salary_currency_assumed`), `salary_period` (+`salary_period_assumed`), `salary_type` ∈ {`disclosed`, `predicted`, `unknown`}. No annualization until period verified; **no cross-currency aggregation anywhere**.
- **Cross-source dedup**: `dedup_candidate_key` (norm-title|norm-company|country hash) as hint only — never auto-merged.

### 3.1 Silver table schemas (documented 2026-12-22 BEFORE creation, per project rule)

**`skillsignal.silver.job_postings`** — current version per posting (SCD-current), CLUSTER BY `posting_key`:

| Column | Type | Source / rule |
| --- | --- | --- |
| posting_key | STRING NOT NULL | `adzuna:{country}:{id}` / `remotive:{id}` |
| source | STRING NOT NULL | envelope `source` |
| source_job_id | STRING NOT NULL | `payload.id` (cast string) |
| country | STRING | envelope/request_context country endpoint code |
| posting_url | STRING | `redirect_url` (quarantine `MISSING_URL` if null/empty) |
| title_raw | STRING NOT NULL | `title` verbatim (quarantine `INVALID_TITLE` if null/len≤2) |
| title_norm | STRING NOT NULL | lower(trim(collapse-whitespace(title)) |
| company_raw / company_norm | STRING | `company.display_name` / normalized; missing → keep, flag `MISSING_COMPANY` |
| canonical_role | STRING NULL | `metadata.role_aliases` alias found in title (longest alias wins) |
| role_match_method | STRING NULL | `alias_in_title` |
| role_confidence | DOUBLE | 0.9 matched / 0.1 unmatched (heuristic, documented) |
| seniority | STRING | principal/lead/senior/junior via title regex; else `unknown` (never fabricated `mid`) |
| seniority_confidence | DOUBLE | 0.8 title-regex hit / 0.0 unknown |
| work_mode | STRING | remote/hybrid/onsite via title+description regex; else `unknown` |
| work_mode_confidence | DOUBLE | 0.8 hit / 0.0 unknown |
| employment_type | STRING | `contract_time` (`full_time`/`part_time`); null → `unknown` |
| contract_nature | STRING | `contract_type` (`permanent`/`contract`); null → `unknown` |
| country_code | STRING | endpoint map gb→GB, de→DE, fr→FR, nl→NL, pl→PL; unresolvable → NULL + `LOCATION_VAGUE` |
| city | STRING | first segment of `location.display_name`; country-only token (e.g. `UK`) → NULL + `LOCATION_VAGUE` |
| location_area | ARRAY<STRING> | `location.area[]` verbatim |
| location_raw | STRING | `location.display_name` verbatim |
| latitude / longitude | DOUBLE | explicit cast, null preserved |
| source_category | STRING | `category.tag` verbatim |
| posted_at | TIMESTAMP NOT NULL | `to_timestamp(created)`; unparseable → quarantine `BAD_TIMESTAMP` |
| salary_min_raw / salary_max_raw | DOUBLE | explicit cast of `salary_min/max`; raw preserved, no conversion |
| salary_currency | STRING NULL | endpoint map gb→GBP etc. — **assumed** |
| salary_currency_assumed | BOOLEAN NOT NULL | true (period/currency never verified for these feeds) |
| salary_period | STRING NULL | `annual` — **assumed** |
| salary_period_assumed | BOOLEAN NOT NULL | true |
| salary_type | STRING NOT NULL | no bounds → `unknown`; bounds + predicted `"1"` → `predicted`; bounds + `"0"` → `disclosed` |
| skills | ARRAY<STRING> | sorted `skill_key`s from `metadata.skill_dictionary` word-boundary regex on title + description_clean |
| dq_flags | ARRAY<STRING> | kept-record flags: `MISSING_COMPANY`, `ROLE_UNMATCHED`, `SALARY_OUTLIER` (not 0<min≤max), `LOCATION_VAGUE` |
| dedup_candidate_key | STRING | md5(title_norm | company_norm | country) — hint only |
| first_seen_at / last_seen_at | TIMESTAMP NOT NULL | envelope `ingested_at` of first/current version |
| last_observed_run_id | STRING | bronze run_id of last observation (idempotency gate) |
| observation_count | INT NOT NULL | 1 on insert; +1 per distinct bronze run_id with unchanged hash |
| source_status | STRING NOT NULL | `observed` only — factual; closure never inferred |
| payload_hash | STRING NOT NULL | current version's bronze hash (change gate) |
| bronze_run_id | STRING NOT NULL | envelope run_id of current version |
| valid_from | TIMESTAMP NOT NULL | SCD2 open time of current version |
| updated_at | TIMESTAMP NOT NULL | last Silver write time |

**`skillsignal.silver.job_postings_history`** — closed SCD2 versions, same columns as `job_postings` plus `valid_to TIMESTAMP NOT NULL`, `closed_reason STRING NOT NULL` (`payload_changed`), `closed_at TIMESTAMP NOT NULL`. CLUSTER BY `posting_key`. A row is closed and archived when a posting's `payload_hash` changes; the current table row is then updated in place.

**`skillsignal.silver.job_skills`** — one row per (posting current version, matched skill), CLUSTER BY `skill_key`: `posting_key STRING NOT NULL`, `skill_key STRING NOT NULL`, `display_name STRING`, `category STRING` (dictionary metadata), `matched_in STRING NOT NULL` (`title` / `description` / `title_and_description`), `payload_hash STRING NOT NULL` (version pin), `extracted_at TIMESTAMP NOT NULL`. Replaced atomically (delete+insert by posting_key) when a posting version changes.

**`skillsignal.quarantine.job_postings`** — CLUSTER BY `reason_code`: `posting_key STRING`, `source STRING`, `reason_code STRING NOT NULL` (`INVALID_TITLE` > `BAD_TIMESTAMP` > `MISSING_URL` > `SALARY_ABSURD` priority; `SALARY_ABSURD` = min<0 or max>10^8), `details STRING` (all triggered reasons), `payload VARIANT`, `payload_hash STRING`, `bronze_run_id STRING`, `quarantined_at TIMESTAMP NOT NULL`, `review_status STRING NOT NULL DEFAULT 'pending'`. Quarantined records never enter Silver; MERGE-idempotent on (posting_key, reason_code, payload_hash) so retried runs never duplicate.

**Unmapped (documented):** `__CLASS__` (opaque source tag), `adref` (opaque tracking param), top-level `count`/`mean` (query-level, not per record), full `description` (not persisted in Silver — Bronze remains source of truth; used only as matching input).

**Loader semantics (idempotent MERGE, one pass over latest bronze version per posting_key):**
1. Not in Silver → INSERT (first_seen=last_seen=envelope ingested_at, observation_count=1, last_observed_run_id=bronze run_id, valid_from=now).
2. In Silver, same `payload_hash`, NEW bronze run_id → observation bump only (last_seen_at, observation_count+1, last_observed_run_id) — never a new version or history row.
3. In Silver, same `payload_hash`, SAME run_id (retry) → no-op (idempotent).
4. In Silver, different `payload_hash` → archive old row to `job_postings_history` (valid_to=now, closed_reason=`payload_changed`) + update current row in place (new version values, valid_from=now, observation_count reset to 1, first_seen_at preserved) + replace `job_skills`.
5. Quarantine MERGE runs before the Silver MERGE; excluded records never reach Silver.

## 4. Data quality rules

| Rule | Action |
| --- | --- |
| title present, len>2 | else quarantine `INVALID_TITLE` |
| company missing | keep, flag `MISSING_COMPANY` |
| posted_at parseable | else quarantine `BAD_TIMESTAMP` |
| role unmatched | keep, low-confidence flag |
| salary sanity (0 < min ≤ max; annualized bounds if computable) | flag `SALARY_OUTLIER`; quarantine only if absurd |
| country unresolvable | keep, NULL country, flag `LOCATION_VAGUE` |
| source_url missing | quarantine `MISSING_URL` |

Quarantine rows land in `skillsignal.quarantine.job_postings` with `reason_code`, payload, and review status — nothing silently discarded.

## 5. Gold contract (snapshot-served)

`*_snap` tables keyed by `snapshot_id` (job_explorer, role_daily_metrics, skill_daily_metrics, source_coverage) + `gold.current_snapshot` one-row atomic pointer. Salary statistics grouped by **verified currency and salary period**; groups without a verified currency carry counts but no salary stats. Views (`v_job_explorer`, `v_role_daily_metrics`, `v_skill_daily_metrics`, `v_source_coverage`, `v_market_overview`) always filter to the published snapshot; the app pins one snapshot ID per page refresh and displays `published_at`.

## 6. Configuration tables (implemented)

`metadata.role_aliases` (13 rows seeded), `metadata.skill_dictionary` (15 rows seeded, configurable), `metadata.api_request_budget` (adzuna 0/disabled; remotive 4/disabled), `metadata.source_policies` (per-source storage/attribution/retention/purge), `metadata.ingestion_runs`, `metadata.query_manifests`, `metadata.checkpoints`, `metadata.snapshot_registry` (empty, run-populated). No synthetic production data.

## 7. Phase 5 additions (Bronze implementation, documented before creation)

- **Bronze envelope tables created**: `skillsignal.bronze.adzuna_jobs`, `skillsignal.bronze.remotive_jobs` — exactly six envelope columns (`run_id STRING`, `source STRING`, `ingested_at TIMESTAMP`, `request_context VARIANT`, `payload VARIANT`, `payload_hash STRING`). No business schema; new/missing/modified source fields require no migration (VARIANT). Current contents: adzuna_jobs 50 persisted smoke records (2026-12-22), remotive_jobs empty.
- **`skillsignal.metadata.posting_observations`** (new, documented here prior to creation): columns `run_id STRING NOT NULL`, `source STRING NOT NULL`, `posting_key STRING NOT NULL`, `observed_at TIMESTAMP NOT NULL`. Purpose: lightweight observation tracking — one row per (run_id, posting_key) for postings fetched with an unchanged payload hash, so `last_seen` evidence exists without duplicating payloads in Bronze. Write is idempotent per logical run (a retried run_id never adds a second observation for the same posting).
- **`api_request_budget` extended** (additive): `monthly_request_limit INT`, `approved_test_calls_remaining INT COMMENT 'user-approved real API test calls; NULL = none approved'`. Usage is derived from `query_manifests`; every attempt — including retries — consumes budget; activation is checked before every external request.
- **`ingestion_runs` extended** (additive): `records_filtered INT`, `records_unchanged INT`, `records_failed INT`, `records_retry_skipped INT` (alongside existing fetched/new/changed columns).
- **Isolated test environment**: `skillsignal.test` schema holds mirror tables (bronze envelopes, metadata mirrors) plus test-only config (sources enabled for the offline MockAdapter, storage allowed). Dry-run tests use mock fixtures exclusively; production tables and production checkpoints are never written or advanced.
- **Hash versioning semantics**: a payload is appended only when its hash differs from the **latest** stored version of the same posting identity (not historical versions). Reverting to an earlier historical value still appends a new version. Identity: `adzuna:{country}:{id}` (country endpoint included until global uniqueness is verified), `remotive:{id}`.

## 8. Phase 5.1 recovery additions (smoke-test incident 2026-12-22)

- **Manifest column contract clarified**: `metadata.query_manifests.request_params` is the canonical column name (as created in Phase 4). The Phase 5 monitoring module initially wrote `request_context`, which failed the first real smoke-test write; fixed 2026-12-22. `request_context` remains the Bronze envelope column name — the two are distinct.
- **Monitoring failures are non-fatal for payloads**: a `query_manifests` write failure never discards a successfully received payload. Records are still classified and ingested; the outage is surfaced on the adapter (`manifest_errors`) and recorded in `ingestion_runs.error_summary`, forcing run status `partial` (data complete, bookkeeping incomplete). Covered by test group `test_monitoring_failure`.
- **Adapter response evidence**: Adzuna responses keep top-level `count` (`adapter.last_count`, scope-completeness) and response headers (`adapter.last_headers`, quota/rate-limit evidence). Real adapters never follow redirects (`allow_redirects=False`) — a redirect could carry credential query params to another host.
- **Smoke-scope semantics**: a single-page run marks its collection scope `partial` when the source reports more available results (total `count` > fetched); the full-scope checkpoint is NOT advanced; partial coverage is never evidence of closed or missing vacancies.

## 9. Phase 6 additions (Silver implementation, 2026-12-22)

- **Tables created and verified** (schema in §3.1, documented before creation): `silver.job_postings` (45 cols, CLUSTER BY posting_key), `silver.job_postings_history` (48 cols), `silver.job_skills` (7 cols, CLUSTER BY skill_key), `quarantine.job_postings` (9 cols, CLUSTER BY reason_code) + exact mirror tables in `skillsignal.test` (prod==test schema verified). DDL: `sql/04_silver_tables.sql`, `sql/05_silver_test_environment.sql`.
- **Implementation**: `src/transformations/silver_transform.py` (VARIANT extraction via `variant_get`, normalization, role/seniority/work-mode/employment classification, salary typing, DQ flags, quarantine priority chain, skill extraction) and `silver_loader.py` (4-step idempotent load: quarantine MERGE → guarded SCD2 history INSERT → current-table MERGE → job_skills delete+insert). Config extended: `SilverTarget` + `silver_target_for(env)`.
- **Full-scope reprocessing semantics (clarified during testing)**: `run_silver_load` processes **all latest Bronze versions per posting_key** every run, not just the triggering run's envelopes. This keeps retries/observation recomputation idempotent; already-quarantined records are re-quarantined each run via MERGE on (posting_key, reason_code, payload_hash) — no duplicates. Verified as an exact no-op by re-running the loader on production after the first load.
- **ANSI-mode note**: `created` parsing uses `try_to_timestamp` (not `to_timestamp`) — ANSI-mode casts RAISE on malformed input, while the `BAD_TIMESTAMP` quarantine rule requires NULL. Format literals must be passed as `F.lit(...)` (Spark Connect treats plain strings as column names).
- **Test suite**: `tests/test_silver_processing.py` — 8 groups, isolated to `skillsignal.test` with fixture payloads only (run ids SL-A…SL-F): initial load+classification, SCD2 change, observation integration (incl. pre-version observation ignored), retry idempotency (full state snapshot), quarantine rules, DQ keep-flags, classification specifics, schema enforcement + production isolation. All 8/8 PASSED.
- **First real load outcomes (r2 bronze → Silver, 2026-12-22)**: 50/50 records to `silver.job_postings` (new=50, history=0), 45 `job_skills` rows, 0 quarantined (no record rejected — exclusion set is empty; DQ keep-flags only: `LOCATION_VAGUE` ×12, `SALARY_OUTLIER` ×1). Salary typing: disclosed 26 / predicted 24; all GBP/annual (assumed=true). Roles: data_engineer ×50 (alias in title), confidence 0.9. Seniority: lead ×2, unknown ×48. Work mode: onsite 8 / hybrid 8 / remote 7 / unknown 27. Employment: full_time 31 / unknown 19. Contract: contract 13 / permanent 10 / unknown 27. Skills: sql 10, python 9, azure 7, dbt 6, databricks 5, aws 3, spark 2, snowflake 2, kubernetes 1; 26 of 50 postings matched no skill — the dominant known limitation: Adzuna search-result `description` is truncated at ~500 chars (§2), so matching covers a bounded excerpt; evidence review of matched snippets found no false positives. `SALARY_OUTLIER` record: `adzuna:gb:6009997368` (bounds £0–£5, clearly bad source data — kept, flagged, never aggregated as salary evidence). Reconciliation: 14/14 checks passed (bronze unchanged 50, 1:1 keys, hashes match, valid_from = envelope ingested_at, observation_count = 1).

## 10. Phase 7 — Gold detailed contract (documented 2026-12-22 BEFORE creation)

Extends §5. All Gold snap tables are keyed by `snapshot_id BIGINT` (unix-epoch seconds of build time), `CLUSTER BY (snapshot_id)`, built with `INSERT … REPLACE WHERE snapshot_id = …` (idempotent rebuild, atomic per table). `gold.current_snapshot` is a one-row atomic pointer; consumption views always filter to the pointer so a page refresh pins one published snapshot. Observed postings are never labeled active vacancies. Publication dates (`posted_at`), SkillSignal ingestion dates (`first_seen_at`) and observation dates (`last_seen_at`) are distinct columns and never conflated.

**`gold.current_snapshot`** (one row): `snapshot_id BIGINT NOT NULL`, `published_at TIMESTAMP NOT NULL`, `built_at TIMESTAMP NOT NULL`, `silver_rows INT NOT NULL`. Updated atomically by a single MERGE (`ON 1=1`) only after all validation checks pass; on failure the pointer is untouched and the app keeps serving the previous snapshot.

**`gold.job_explorer_snap`** — grain: **one row per currently-observed posting (Silver current version) per snapshot**. Business purpose: application-ready records for the paginated job explorer and all record-level filters. Columns: `snapshot_id`, `posting_key`, `source`, `title_raw` (display), `country` (endpoint code), `country_code`, `city` (nullable), `location_area ARRAY<STRING>`, `canonical_role` (nullable), `company_norm`, `company_raw`, `seniority`, `work_mode`, `employment_type`, `contract_nature`, `skills ARRAY<STRING>`, `salary_min_raw`, `salary_max_raw`, `salary_type`, `salary_currency`, `salary_currency_assumed`, `salary_period`, `salary_period_assumed`, `posted_at`, `first_seen_at`, `last_seen_at`, `observation_count`, `dq_flags ARRAY<STRING>`, `posting_url` (original URL — Adzuna attribution duty). Filters supported: country/city/role/seniority/company/work mode/employment type/skill (`array_contains`)/salary range (within verified groups only)/publication date/source.

**`gold.role_daily_metrics_snap`** — grain: **(snapshot_id, metric_date, country_code, canonical_role, seniority, work_mode)** where `metric_date = DATE(posted_at)` (PUBLICATION date). Metrics: `postings_observed INT` (distinct posting_keys published that day in the combo), `postings_new INT` (of those, first seen by SkillSignal the SAME day: `DATE(first_seen_at) = metric_date`), `distinct_companies INT` (distinct `company_norm`, NULL company counted as `unknown`). Business purpose: daily posting trends and distributions by country/role/seniority/work mode; views aggregate across dimensions (each posting contributes exactly once per snapshot — no double counting). `canonical_role` NULL (unmatched) is labeled `unmatched`.

**`gold.skill_daily_metrics_snap`** — grain: **(snapshot_id, metric_date, country_code, canonical_role, skill_key)** where `metric_date = DATE(posted_at)`. Metrics: `postings_with_skill INT` (distinct posting_keys published that day, in that country/role, mentioning the skill), `postings_in_group INT` (denominator: distinct posting_keys published that day in that country/role), `demand_pct DOUBLE` (`postings_with_skill / postings_in_group`). Business purpose: skill demand percentage and rankings (views rank within country or role partitions). **Coverage caveat (mandatory display)**: Adzuna search-result descriptions are truncated ~500 chars, so extraction covers a bounded excerpt; a non-matched skill is NOT proof the employer does not require it. Extraction coverage (share of postings with ≥1 skill) is published in `source_coverage_snap`.

**`gold.source_coverage_snap`** — grain: **(snapshot_id, source, country_code)**. Metrics: `postings_observed`, `postings_new_in_snapshot` (first_seen_at on the build date), `distinct_companies`, `postings_with_skills` / `postings_without_skills` (extraction coverage), `postings_salary_disclosed` / `predicted` / `unknown` (COUNTS ONLY — no salary statistics), `postings_salary_excluded_from_stats` (SALARY_OUTLIER flagged — excluded from any future statistics), `first_posted_at` / `last_posted_at` (publication range), `last_ingested_at` (max first_seen_at — newest payload ingested), `last_observed_at` (max last_seen_at — newest observation). Business purpose: source coverage and data freshness, with the three date semantics kept distinct.

**Views (all filter to `gold.current_snapshot`)**: `v_job_explorer`, `v_role_daily_metrics`, `v_skill_daily_metrics` (joined with `metadata.skill_dictionary` for `display_name`/`category`), `v_source_coverage` — each includes `published_at` so the app displays which snapshot it serves. `v_market_overview` — one row of KPIs (postings, distinct companies, countries, roles, postings_new, work-mode and seniority splits, extraction coverage, salary coverage counts, `salary_benchmarks_available BOOLEAN` + explicit `salary_benchmark_note` when unavailable, publication range, snapshot_id, published_at). `v_salary_benchmarks` — median/p25/p75 of disclosed `salary_min_raw`/`salary_max_raw` per (country_code, verified salary_currency, verified salary_period, canonical_role) **only for groups where `salary_currency_assumed = false AND salary_period_assumed = false`**, excluding SALARY_OUTLIER records; with the current data (all currency/period assumptions unverified) it returns ZERO rows — unavailable metrics are returned explicitly, never fabricated. `v_skill_cooccurrence` — distinct postings per skill pair from the published snapshot's `skills` arrays; weak evidence under the truncation caveat, labeled accordingly.

**Publication flow (`src/gold/`)**: 1) register snapshot (`status=building`, `run_id=gold-build-<snapshot_id>`) in `metadata.snapshot_registry` (MERGE on snapshot_id — retries never duplicate registry rows); 2) build all four snap datasets with `REPLACE WHERE snapshot_id`; 3) validation gate — job-explorer count == Silver count, posting_key 1:1 both directions, sum(role_daily.postings_observed) == Silver count, per-skill counts match `silver.job_skills`, demand_pct ∈ [0,1] with denominators > 0, source_coverage sums == Silver count and salary-type counts sum to Silver count, non-empty snapshot (empty Silver fails explicitly), quarantine-rate ≤ 20%, no unverified salary benchmarks; results stored in `registry.checks`; 4) only if all pass: atomic `MERGE` of `gold.current_snapshot` + registry `status=published, published_at=now`; on any failure: registry `status=failed`, pointer untouched, previous snapshot keeps serving. Retry with the same snapshot_id is an idempotent rebuild. No automatic retention/deletion of old snapshots (manual policy later).

### 10.1 Phase 7 implementation outcomes (2026-12-22)

- **Objects created** (DDL `sql/06_gold_tables.sql` + test mirrors `sql/07_gold_test_environment.sql`, prod==test schema verified): 5 Gold tables (job_explorer_snap 29 cols, role_daily_metrics_snap 9, skill_daily_metrics_snap 8, source_coverage_snap 16, current_snapshot 4) + 7 views (v_job_explorer, v_role_daily_metrics, v_skill_daily_metrics, v_source_coverage, v_market_overview, v_salary_benchmarks, v_skill_cooccurrence) + 6 test mirrors and 7 test-pinned views in `skillsignal.test`.
- **Implementation**: `src/gold/builder.py` (4 idempotent INSERT … REPLACE WHERE datasets) + `src/gold/publisher.py` (register → build → 12-check gate → atomic INSERT OVERWRITE pointer → registry checks/row_counts VARIANT; `GoldPublicationFailed`; injectable validator for forced-failure tests). Config: `GoldTarget` + `gold_target_for(env)` in `src/ingestion/config.py`.
- **Test suite**: `tests/test_gold_publication.py` 7/7 PASSED (GL-A…GL-G), fixtures only in `skillsignal.test`, production isolation asserted. Failures caught and fixed during testing: validation skill-check used GROUP BY/HAVING whose EMPTY result (zero mismatches) crashed `.first()` — wrapped in an outer count; `dict(Row)` → `asDict()`; fixture expectation corrected (Silver maps manager titles to seniority `lead`, verified against the Silver row before changing the test).
- **First production snapshot** `1797962817` published 2026-12-22 18:07:21 UTC (run_id `gold-build-1797962817`, built 18:06:57) from the 50 real Silver postings: all 12 validation checks passed; row counts explorer 50 / role_daily 25 / skill_daily 33 / source_coverage 1. Registry row `status=published` with checks + row_counts VARIANT.
- **Silver→Gold reconciliation 9/9** (registry, 1:1 keys, field fidelity on all shared columns, role distribution, salary typing 26/24/0 + outlier excluded + 0 verified benchmark rows, per-skill counts, per-group denominators equal Silver per-(date, country, role) counts with demand_pct = with/in everywhere, coverage internal consistency, Bronze/Silver untouched). Prod retry with the same snapshot_id = exact no-op.
- **Serving semantics confirmed**: views pin the published snapshot; a forced-failure publication (GL-E) leaves the previous snapshot serving; empty Silver fails explicitly (GL-F).

## 11. Phase 8 — Pipeline orchestration tables (documented 2026-12-22 BEFORE creation)

Two new observability tables; everything else reuses existing metadata tables unchanged (`query_manifests`, `ingestion_runs`, `posting_observations`, `checkpoints`, `snapshot_registry`). Writes are MERGE-idempotent — a retried task or pipeline never duplicates rows. Environment routing follows the existing target objects: prod runs write `skillsignal.metadata.*`, test runs write `skillsignal.test.*` mirrors.

**`skillsignal.metadata.pipeline_runs`** — one row per pipeline run (grain: pipeline_run_id; MERGE on pipeline_run_id — retry of the same run updates in place):

| Column | Type | Notes |
| --- | --- | --- |
| pipeline_run_id | STRING NOT NULL | `pipeline-<job_run_id>` (or explicit test id); identical across all tasks of a run |
| job_run_id | BIGINT | Databricks job run id; NULL when run outside a job |
| environment | STRING NOT NULL | `prod` / `test` |
| execution_mode | STRING NOT NULL | `dry_run` / `reprocess_existing` / `daily_ingestion` |
| sources | STRING | selected sources (comma-separated) as requested |
| processing_date | DATE | reference date; informational (adapters use source-relative windows) |
| allow_external_calls | BOOLEAN NOT NULL | master gate value for this run |
| status | STRING NOT NULL | `running` → `succeeded` / `partial` / `failed` / `interrupted` |
| started_at | TIMESTAMP NOT NULL | pipeline start (preflight) |
| ended_at | TIMESTAMP | set by run_finalization (always, even after upstream failure) |
| task_summary | VARIANT | task_key → status map, written by finalization |
| metrics | VARIANT | rolled-up metrics: bronze counters, silver write counts, gold publication outcome, api_calls_used |
| error | STRING | primary failure reason, if any |

CLUSTER BY (pipeline_run_id). `partial` = pipeline completed with incomplete ingestion scope (data present, coverage incomplete — never interpreted as vacancy closure). `interrupted` = a `running` row stale for > 6 hours (crashed/interrupted run), marked by the next preflight/finalization.

**`skillsignal.metadata.pipeline_task_runs`** — one row per task run (grain: (pipeline_run_id, task_key); MERGE on both — retry updates in place):

| Column | Type | Notes |
| --- | --- | --- |
| pipeline_run_id | STRING NOT NULL | joins pipeline_runs |
| task_key | STRING NOT NULL | preflight_validation / bronze_ingestion / silver_processing / gold_publication / run_finalization |
| environment | STRING NOT NULL | prod / test |
| status | STRING NOT NULL | `running` → `succeeded` / `failed` / `skipped` |
| started_at | TIMESTAMP NOT NULL | |
| ended_at | TIMESTAMP | |
| metrics | VARIANT | task-specific: bronze counters + api_calls; silver predicted counts; gold snapshot_id/status/row_counts or skip reason |
| error | STRING | failure reason, if any |

CLUSTER BY (pipeline_run_id). `skipped` is recorded by the task itself when it intentionally skips (e.g., disabled source, unchanged Silver); platform-level skips (task never started because an upstream failed) leave no row — the Databricks job run report shows those, and finalization's task_summary marks them `not_run`.

Credentials never appear in any column, metric, or log line.
