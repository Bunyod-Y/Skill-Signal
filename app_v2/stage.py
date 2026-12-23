"""Assemble a fresh local Databricks source folder. No deployment or network."""

from pathlib import Path
from shutil import copy2, copytree
from tempfile import mkdtemp

root = Path(__file__).resolve().parent
if not (root / "dist/index.html").is_file():
    raise SystemExit("Build the frontend first.")
parent = root / "release"
parent.mkdir(exist_ok=True)
target = Path(mkdtemp(prefix="skillsignal-", dir=parent))
for name in ["requirements.txt", "app.yaml", "server.py", "gold.py"]:
    copy2(root / name, target / name)
(target / "legacy").mkdir()
for name in ["config.py", "queries.py"]:
    copy2(root.parent / "app" / name, target / "legacy" / name)
copytree(root / "dist", target / "dist")
print(target)
