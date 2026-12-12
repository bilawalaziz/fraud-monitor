"""Stage the Lambda code and its Linux x86_64 dependencies into serverless/.build/."""

import argparse
import platform
import shutil
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SERVERLESS = REPO / "serverless"
OUT = SERVERLESS / ".build"
LAMBDA_PYTHON = "3.13"
SHARED = [
    "app/__init__.py",
    "app/rules/__init__.py",
    "app/rules/engine.py",
    "app/rules/rulesets/1.json",
    "app/rules/triage.py",
    "app/contracts/__init__.py",
    "app/contracts/review.py",
    "app/contracts/wire.py",
    "app/workflow/__init__.py",
    "app/workflow/state.py",
]


def build() -> None:
    if OUT.exists():
        shutil.rmtree(OUT)
    shutil.copytree(
        SERVERLESS / "src" / "fraud_review",
        OUT / "fraud_review",
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
    )
    for rel in SHARED:
        dest = OUT / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(REPO / rel, dest)
    subprocess.run(
        [
            "uv",
            "pip",
            "install",
            "--quiet",
            "--target",
            str(OUT),
            "--python-platform",
            "x86_64-manylinux_2_28",
            "--python-version",
            LAMBDA_PYTHON,
            "--only-binary",
            ":all:",
            "-r",
            str(SERVERLESS / "requirements.txt"),
        ],
        check=True,
    )
    print(f"built {OUT}")


def check() -> None:
    if sys.platform != "linux" or platform.machine() != "x86_64":
        print("skipping the import check: the bundle holds Linux x86_64 wheels")
        return
    running = "{}.{}".format(*sys.version_info)
    if running != LAMBDA_PYTHON:
        sys.exit(f"the import check needs Python {LAMBDA_PYTHON} (Lambda), not {running}")
    modules = sorted(
        f"fraud_review.handlers.{p.stem}"
        for p in (OUT / "fraud_review" / "handlers").glob("*.py")
        if p.stem != "__init__"
    )
    code = "import importlib, sys\nfor m in sys.argv[1:]:\n    importlib.import_module(m)\n"
    # Bundle first so its packages win; boto3 comes from the environment, as in Lambda.
    subprocess.run(
        [sys.executable, "-I", "-c", f"import sys; sys.path[:0] = [{str(OUT)!r}]\n" + code]
        + modules,
        check=True,
    )
    print(f"imported {len(modules)} handler modules from the bundle")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="import every handler afterwards")
    args = parser.parse_args()
    build()
    if args.check:
        check()


if __name__ == "__main__":
    main()
