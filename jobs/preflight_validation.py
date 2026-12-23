"""preflight_validation task of 'SkillSignal - Daily Market Intelligence'.

Validates catalog/schemas/tables, schema contracts, source configuration,
secret EXISTENCE (values are never read or logged), dictionary versions,
and the absence of overlapping runs — BEFORE any processing. Fails closed:
the task exits non-zero on any failed check, which skips the downstream
bronze/silver/gold tasks (run_finalization still runs).

Task parameters arrive as sys.argv KEY=VALUE pairs substituted by the job:
  pipeline_run_id=pipeline-{{job.run_id}}  environment={{job.parameters.environment}}
  execution_mode={{job.parameters.execution_mode}}  sources={{job.parameters.sources}}
  processing_date={{job.parameters.processing_date}}
  allow_external_calls={{job.parameters.allow_external_calls}}
  snapshot_id={{job.parameters.snapshot_id}}  job_run_id={{job.run_id}}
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

from orchestration.common import parse_params, get_dbutils  # noqa: E402
from orchestration.tasks import run_preflight_task  # noqa: E402


def parse_task_args(argv):
    raw = {}
    for arg in argv[1:]:
        if "=" in arg:
            key, value = arg.split("=", 1)
            raw[key.strip()] = value
    return raw


if __name__ == "__main__":
    spark = SparkSession.builder.getOrCreate()
    # strict=False: invalid parameters must be RECORDED by preflight's
    # parameters_valid check (evidence in pipeline_task_runs), not lost in
    # an unrecorded crash.
    params = parse_params(parse_task_args(sys.argv), strict=False)
    metrics = run_preflight_task(spark, params, dbutils=get_dbutils())
    print("preflight passed. checks:", sorted(metrics["checks"]))
