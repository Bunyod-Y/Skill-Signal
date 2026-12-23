-- Phase 8: isolated test mirrors for the pipeline orchestration tables.
-- Same semantics as the prod tables (verified prod==test schema after creation).
-- Test runs of the orchestration write ONLY here, never to skillsignal.metadata.

CREATE TABLE IF NOT EXISTS skillsignal.test.pipeline_runs
LIKE skillsignal.metadata.pipeline_runs;

CREATE TABLE IF NOT EXISTS skillsignal.test.pipeline_task_runs
LIKE skillsignal.metadata.pipeline_task_runs;