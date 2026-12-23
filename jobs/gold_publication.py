"""gold_publication task of 'SkillSignal - Daily Market Intelligence'.

Thin wrapper ONLY — all publication logic lives in src/gold (publisher).
Publishes a new snapshot ONLY when Silver content actually changed:
  - identical Silver (null-safe over all Gold-served columns) -> SKIP, no
    unnecessary snapshot; empty Silver with a published pointer -> SKIP.
  - empty Silver with no pointer -> explicit failure.
  - validation failure -> registry 'failed', pointer untouched, the PREVIOUS
    published snapshot keeps serving.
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

from orchestration.common import parse_params  # noqa: E402
from orchestration.tasks import run_gold_task  # noqa: E402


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
    metrics = run_gold_task(spark, params)
    print("gold_publication done. action=%s snapshot_id=%s"
          % (metrics.get("action"),
             metrics.get("snapshot_id", metrics.get("published_snapshot_id"))))
