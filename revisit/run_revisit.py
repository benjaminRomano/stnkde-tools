"""Rebuild the complete-year study after the common graph exists."""

import argparse
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parent


def run_script(name):
    subprocess.run([sys.executable, str(ROOT / name)], cwd=ROOT, check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--build", action="store_true", help="Build the evidence readers and offline explorer"
    )
    parser.add_argument("--download", action="store_true", help="Verify or fetch the frozen data")
    args = parser.parse_args()
    if args.download:
        run_script("download_data.py")

    for name in ["analyze.py", "validate_frontend.py", "build_artifact.py", "build_investigation.py"]:
        run_script(name)

    if args.build:
        subprocess.run(["node", "package_evidence.mjs"], cwd=ROOT, check=True)
        for command in [["npm", "ci"], ["npm", "run", "build"]]:
            subprocess.run(command, cwd=ROOT / "site", check=True)
        run_script("package_explorer.py")
    print("Complete-year results ready for 2013–2025.")


if __name__ == "__main__":
    main()
