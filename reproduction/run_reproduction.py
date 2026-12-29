"""Run the reconstruction with the configured PostGIS database."""

import argparse
import json
from pathlib import Path
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parent
RESULTS = ROOT / "results"
if not __package__:
    sys.path.insert(0, str(ROOT.parent))

import psycopg
from reproduction import large_figures, pipeline, validate_database
from reproduction.figures import planar_kde


def run_tests():
    suite = unittest.defaultTestLoader.discover(
        str(ROOT.parent / "tests"), top_level_dir=str(ROOT.parent)
    )
    log = RESULTS / "unit-tests.txt"
    with log.open("w") as stream:
        result = unittest.TextTestRunner(stream=stream, verbosity=2).run(suite)
    if not result.wasSuccessful() or not result.testsRun:
        raise SystemExit(log.read_text())
    return {
        "passed": result.testsRun - len(result.skipped),
        "skipped": len(result.skipped),
        "log": "results/unit-tests.txt",
    }


def call(script):
    subprocess.run([sys.executable, str(ROOT / script)], cwd=ROOT, check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--download", action="store_true", help="Verify cached sources and fetch missing inputs"
    )
    parser.add_argument("--build", action="store_true", help="Build and package the interactive report")
    args = parser.parse_args()
    RESULTS.mkdir(exist_ok=True)
    if args.download:
        call("download_data.py")
        call("download_context.py")

    tests = run_tests()
    geoms, arrays = pipeline.run()
    validate_database.main()
    # Render the very same fields that were just validated. Recomputing all
    # four stages for the figures would also risk reading a different snapshot.
    with psycopg.connect(pipeline.DSN) as conn:
        conn.execute("SET search_path TO repro,public")
        heat = planar_kde(conn)
    large_figures.render(geoms, arrays, heat)

    # Record what actually ran. Repackaging an existing report must never
    # manufacture a successful test result or change its provenance.
    summary = json.loads((RESULTS / "summary.json").read_text())
    summary["validation"]["analytical_tests"] = tests
    summary["validation"]["database_integrity"] = json.loads(
        (RESULTS / "database-validation.json").read_text()
    )
    for directory in [RESULTS, ROOT / "site/public"]:
        (directory / "summary.json").write_text(json.dumps(summary, indent=2, allow_nan=False))

    if args.build:
        for command in [["npm", "ci"], ["npm", "run", "build"]]:
            subprocess.run(command, cwd=ROOT / "site", check=True)
        call("package_report.py")
    print("Analysis and matched-coverage figures regenerated.")


if __name__ == "__main__":
    main()
