"""Stage the Lambda code into serverless/.build/, the CodeUri in template.yaml.

Copies fraud_review and the modules it shares with the Kafka path (app/rules and
app/workflow/state.py), then installs requirements.txt as Linux x86_64 wheels for Python 3.13.
boto3 is not bundled: the Lambda runtime provides it.

  uv run python serverless/scripts/build_bundle.py           # build
  uv run python serverless/scripts/build_bundle.py --check   # build, then import every handler
                                                              # from the bundle (Linux x86_64 only)
"""

import argparse
import platform
import shutil
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SERVERLESS = REPO / "serverless"
OUT = SERVERLESS / ".build"
SHARED = [
    "app/__init__.py",
    "app/rules/__init__.py",
    "app/rules/registry.py",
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
            "3.13",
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
    modules = sorted(
        f"fraud_review.handlers.{p.stem}"
        for p in (OUT / "fraud_review" / "handlers").glob("*.py")
        if p.stem != "__init__"
    )
    code = "import importlib, sys\nfor m in sys.argv[1:]:\n    importlib.import_module(m)\n"
    # The bundle goes first on sys.path, so its packages win; boto3 comes from the
    # environment, as it comes from the runtime in Lambda.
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
