"""run_finalization task of 'SkillSignal - Daily Market Intelligence'.

Depends on ALL four upstream tasks with an all_done outcome, so it executes
even when they fail or are skipped. It closes the pipeline_runs row
(status succeeded/partial/failed, ended_at, task_summary, rolled-up metrics
including api_calls_used, primary error), backfills 'skipped' rows for
upstream tasks that never executed, marks stale 'running' rows (>6h) as
'interrupted', and NEVER raises — bookkeeping is best-effort.
"""
import sys
from pathlib import Path


def _repo_root() -> Path:
    """Locate the skill-signal repo root. Serverless job tasks execute this
    script through an IPython exec wrapper where __file__ is NOT defined,
    and Jobs may materialize it in a temp dir: try the __file__-derived
    candidate only when available, then the canonical workspace copy."""
    candidates = []
    _fname = globals().get("__file__")
    if _fname:
        candidates.append(Path(_fname).resolve().parents[1])
    candidates.append(
        Path("/Workspace/Users/bunyodyokubov3102@gmail.com/skill-signal"))
    for candidate in candidates:
        if (candidate / "src" / "orchestration").is_dir():
            return candidate
    raise RuntimeError("cannot locate skill-signal repo root (src/orchestration)")


ROOT = _repo_root()
sys.path.insert(0, str(ROOT / "src"))

from pyspark.sql import SparkSession  # noqa: E402

from orchestration.tasks import run_finalization_task  # noqa: E402


def parse_task_args(argv):
    raw = {}
    for arg in argv[1:]:
        if "=" in arg:
            key, value = arg.split("=", 1)
            raw[key.strip()] = value
    return raw


if __name__ == "__main__":
    spark = SparkSession.builder.getOrCreate()
    # raw dict, NOT pre-parsed params: finalization must survive even a
    # parameter set that no other task could parse (lenient parse inside).
    result = run_finalization_task(spark, parse_task_args(sys.argv))
    print("run_finalization done:", result)
