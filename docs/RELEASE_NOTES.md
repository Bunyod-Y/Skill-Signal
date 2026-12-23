# Release Notes — SkillSignal v0.1.0-mvp

**Release date**: 2026-12-23  
**Status**: first version-controlled MVP release candidate  
**Platform**: Databricks Free Edition (serverless, no paid resources)

## Summary

SkillSignal v0.1.0-mvp is the first complete release of the data career intelligence platform: governed ingestion from public job APIs, a Bronze → Silver → Gold medallion pipeline with SCD Type 2 history and snapshot-published serving, a five-task Lakeflow orchestration job, and a private read-only Streamlit app — all built, tested, and acceptance-validated end-to-end.

## What this release contains

* **Infrastructure & contracts** (Phases 1–4): Unity Catalog `skillsignal` with bronze/silver/gold/metadata/quarantine (+test) schemas, documented data contracts, metadata configuration tables (API budgets, source policies, dictionaries).
* **Bronze ingestion** (Phase 5): Adzuna and Remotive adapters with retries, throttling, and pagination; budget guard consulted before every attempt; SHA-256 payload-hash versioning (immutable raw envelopes); idempotent logical runs; per-scope checkpoints; a mock adapter for offline tests. First authorized Adzuna run completed 2026-12-22: 50 GB data-engineer postings persisted, all payload hashes verified.
* **Silver processing** (Phase 6): 45-column normalized postings with role/seniority/work-mode/employment classification, salary typing with currency/period assumption flags, DQ keep-flags (LOCATION_VAGUE, SALARY_OUTLIER), quarantine priority chain, guarded SCD Type 2 history, idempotent MERGE loader.
* **Gold publication** (Phase 7): snapshot-scoped serving tables + a 12-check validation gate + atomic pointer swap; failed publication never moves the pointer. First production snapshot `1797962817` published 2026-12-22 with 9/9 Silver→Gold reconciliation.
* **Orchestration** (Phase 8): Lakeflow job with fail-closed preflight, three execution modes, gold skip-if-unchanged, never-throwing finalization, and full observability (pipeline_runs, pipeline_task_runs). Production reprocessing verified: 0 API calls, exact Silver no-op.
* **App** (Phases 9–9.1): private read-only Databricks App with five pages, snapshot-pinned SELECT-only SQL, sanitized errors, least-privilege service principal (exactly 7 read-only grants), OAuth-gated privacy, end-to-end acceptance against the published snapshot.

## Validation evidence

* Test suites (all passing, isolated `skillsignal.test` schema): bronze 6/6, silver 8/8, gold 7/7, orchestration 8/8.
* App query suite: 6/6 groups against production Gold (read-only), which caught and fixed four real defects before deployment.
* Production snapshot `1797962817`: 50 observed postings, 40 companies, 24 with skills (48%), 26 disclosed + 24 predicted salaries, benchmarks correctly unavailable (0 verified currency/period groups), 1 salary outlier excluded and disclosed.
* Phase 9.1 acceptance: all five pages rendered with real Gold data; filters and 4-page pagination verified; snapshot consistency verified; unauthenticated requests receive only an OAuth redirect; grant audit clean (7 read-only grants, nothing else).

## Safety posture

* Zero external API requests by default: both sources disabled in `api_request_budget`, `allow_external_calls=false` in both environments, job schedule PAUSED.
* Secrets only in the Databricks secret scope `skillsignal`; never in code, logs, or this repository.
* No raw payloads, credentials, or test outputs in the repository — all data lives in Unity Catalog.
* App: private (workspace OAuth), read-only by construction, sanitized error surface.

## Known limitations

* Small, narrow sample (50 postings, one Adzuna query page, GB, data-engineer scope, 2026-12-22) — demonstrates the platform, not the market.
* Remotive implemented but disabled pending full ToS review; remaining Adzuna allowance unknown.
* Salary benchmarks unavailable by design (all observed salaries have assumed currency/period).
* High "unknown" rates for seniority/work-mode classification in this sample (disclosed in the app).
* Snapshot retention/cleanup not automated (roadmap item F).

## Upgrade & rollback notes

* Code changes: run the relevant test suites first (runbook §8), redeploy the app only with compute ACTIVE (runbook §9), re-create the job from `deploy/job_daily_market_intelligence.json` if task definitions changed.
* Data: new snapshots supersede atomically; a failed publication keeps the previous snapshot serving — no manual rollback is required for serving.
* API sources and the schedule stay disabled/paused until explicitly approved.
