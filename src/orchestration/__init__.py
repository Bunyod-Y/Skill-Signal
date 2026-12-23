"""SkillSignal pipeline orchestration (Phase 8).

Thin wrappers over the existing ingestion / transformations / gold modules,
plus parameter parsing, preflight validation and run finalization. No
business logic lives here.
"""
from orchestration.common import (
    PipelineParams, parse_params, get_dbutils, EXECUTION_MODES, ENVIRONMENTS,
    SUPPORTED_SOURCES, TASK_KEYS, PIPELINE_RUNS_TABLE, PIPELINE_TASK_RUNS_TABLE,
)
from orchestration.preflight import run_preflight
from orchestration.tasks import (
    run_preflight_task, run_bronze_task, run_silver_task, run_gold_task,
    run_finalization_task, PreflightTaskError, BronzeTaskError, GoldTaskError,
)

__all__ = [
    "PipelineParams", "parse_params", "get_dbutils",
    "EXECUTION_MODES", "ENVIRONMENTS", "SUPPORTED_SOURCES", "TASK_KEYS",
    "PIPELINE_RUNS_TABLE", "PIPELINE_TASK_RUNS_TABLE",
    "run_preflight", "run_preflight_task", "run_bronze_task",
    "run_silver_task", "run_gold_task", "run_finalization_task",
    "PreflightTaskError", "BronzeTaskError", "GoldTaskError",
]
