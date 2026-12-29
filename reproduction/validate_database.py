"""Read-only checks against persisted reconstruction output."""

import json

import numpy as np
import psycopg

if __package__:
    from .pipeline import ASSIGNMENT, AXES, DATA, DSN, RESULTS
else:
    from pipeline import ASSIGNMENT, AXES, DATA, DSN, RESULTS


def require(condition, message):
    if not condition:
        raise ValueError(message)


def check_database(conn, expected_records):
    total, located = conn.execute("SELECT count(*), count(geom) FROM event").fetchone()
    require(total == expected_records, "Input event count differs from the source manifest")
    checks = {"input_records_accounted_for": total}

    # A located event with no valid hour still belongs in the annual totals.
    # Count the eligible records from source rows, independently of the estimator.
    expected = {}
    for method, assigned, annual, hourly in conn.execute(
        """
        SELECT method, count(*), count(e.year) FILTER (WHERE a.accepted),
               count(e.hour) FILTER (WHERE a.accepted)
        FROM assignment a JOIN event e ON e.id = a.event_id GROUP BY method ORDER BY method
    """
    ):
        require(assigned == located, f"Incomplete {method} assignments")
        checks[method + "_assignment_count"] = assigned
        expected[method] = {"year": annual, "hour": hourly}

    if located:
        require(expected.keys() == set(ASSIGNMENT.values()), "Missing assignment method")

    valid = conn.execute("SELECT bool_and(length>0 AND length<=50.00001) FROM lixel").fetchone()[0]
    require(valid, "Missing or invalid lixel lengths")
    checks["lixel_lengths_valid"] = True
    runs = dict(conn.execute("SELECT id, status FROM analysis_run ORDER BY id"))
    required = {f"{axis}-{stage}" for axis in AXES for stage in ASSIGNMENT}
    require(set(runs) == required and all(s == "complete" for s in runs.values()), "Incomplete runs")
    checks["completed_runs"] = list(runs)

    stored = {
        run: (rows, count)
        for run, rows, count in conn.execute(
            "SELECT run_id, count(*), sum(count) FROM density GROUP BY run_id"
        )
    }
    for axis in AXES:
        for stage, method in ASSIGNMENT.items():
            run = f"{axis}-{stage}"
            rows, count = stored.get(run, (0, 0))
            eligible = expected[method][axis] if located else 0
            require(count == eligible, f"Raw counts differ for {run}")
            checks[run] = {"persisted_cells": rows, "raw_counts_conserved": count}
    checks["zero_count_smoothing_preserved"] = conn.execute(
        """
        SELECT EXISTS (SELECT 1 FROM density
                       WHERE count=0 AND density>0 AND run_id='hour-corrected')
    """
    ).fetchone()[0]
    return checks


def main():
    manifest = json.loads((DATA / "sources.json").read_text())
    with psycopg.connect(DSN) as conn:
        conn.execute("SET search_path TO repro,public")
        checks = check_database(conn, manifest["crashes"]["rows"])
    require(checks["zero_count_smoothing_preserved"], "Expected smoothed zero-count cells")
    with np.load(RESULTS / "densities.npz") as results:
        for name in results.files:
            values = results[name]
            require(np.isfinite(values).all() and (values >= 0).all(), f"Invalid values in {name}")
    checks["export_arrays_finite_nonnegative"] = True
    (RESULTS / "database-validation.json").write_text(json.dumps(checks, indent=2))
    print(json.dumps(checks, indent=2))


if __name__ == "__main__":
    main()
