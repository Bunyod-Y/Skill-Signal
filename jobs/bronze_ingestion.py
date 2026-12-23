"""bronze_ingestion task of 'SkillSignal - Daily Market Intelligence'.

Thin wrapper ONLY — all ingestion logic lives in src/ingestion (BronzeRunner,
adapters, BudgetGuard, Monitoring). Per execution mode:
  reprocess_existing: NO fetch at all (recorded, zero external calls)
  dry_run:            MockAdapter fixtures in skillsignal.test (no network)
  daily_ingestion:    external requests ONLY when allow_external_calls=true
                      AND source policy allows storage AND budget row is active
                      AND the per-request BudgetGuard allows it. Disabled or
                      unauthorized sources are recorded skips, never retried.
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
from orchestration.tasks import run_bronze_task  # noqa: E402


def parse_task_args(argv):
    raw = {}
    for arg in argv[1:]:
        if "=" in arg:
            key, value = arg.split("=", 1)
            raw[key.strip()] = value
    return raw


if __name__ == "__main__":
    spark = SparkSession.builder.getOrCreate()
    params = parse_params(parse_task_args(sys.argv), strict=False)
    metrics = run_bronze_task(spark, params, dbutils=get_dbutils())
    print("bronze_ingestion done. mode=%s sources=%s partial=%s api_calls_used=%s"
          % (params.execution_mode, sorted(metrics.get("sources", {})),
             metrics.get("partial"), metrics.get("api_calls_used")))
