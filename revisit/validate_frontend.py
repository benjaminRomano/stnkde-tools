"""Compare the shipped browser estimator with direct CSV + DB + sparse graph sums."""

import calendar
import csv
import json
import subprocess
import sys
from pathlib import Path
import numpy as np
import psycopg

ROOT = Path(__file__).resolve().parent
if not __package__:
    sys.path.insert(0, str(ROOT.parent))

from reproduction.estimator import H, kernel
from reproduction.network import load_distances
from reproduction.pipeline import DSN, RESULTS, parse_time

configs = [
    dict(a=2013, b=2013, axis="year", bin=0, metric="injury", bandwidth=75, kernel="quartic"),
    dict(a=2025, b=2025, axis="year", bin=0, metric="all", bandwidth=100, kernel="epanechnikov"),
    dict(a=2013, b=2019, axis="hour", bin=0, metric="injury", bandwidth=50, kernel="quartic"),
    dict(a=2021, b=2025, axis="hour", bin=16, metric="injury", bandwidth=75, kernel="epanechnikov"),
    dict(a=2022, b=2025, axis="month", bin=8, metric="injury", bandwidth=75, kernel="quartic"),
    dict(a=2013, b=2025, axis="month", bin=1, metric="all", bandwidth=100, kernel="quartic"),
]


def main():
    data = json.loads((ROOT / "results/explorer.json").read_text())
    ids = [road["id"] - 1 for road in data["lixels"]]
    graph = json.loads((ROOT / "results/validation.json").read_text())["graph_sha256"]
    with psycopg.connect(DSN) as conn:
        size = conn.execute("SELECT count(*) FROM repro.lixel").fetchone()[0]
        distances = load_distances(RESULTS, graph, size, H)[ids]
        assignments = dict(
            conn.execute("SELECT event_id,lixel_id FROM revisit_2025.assignment WHERE accepted")
        )
    with (ROOT / "data/crashes.csv").open(newline="") as source:
        rows = list(csv.DictReader(source))
    expected = []
    for c in configs:
        counts = np.zeros(distances.shape[1])
        raw = counts.copy()
        for r in rows:
            y = int(r["crash_date"][:4])
            if not c["a"] <= y <= c["b"] or int(r["collision_id"]) not in assignments:
                continue
            lid = assignments[int(r["collision_id"])] - 1
            n = 1 if c["metric"] == "all" else int(int(r["number_of_persons_injured"] or 0) > 0)
            if c["axis"] == "year":
                counts[lid] += n
                raw[lid] += n
                continue
            if c["axis"] == "month":
                bin = int(r["crash_date"][5:7]) - 1
                cycle = 12
                T = 1
            else:
                clock = parse_time(r.get("crash_time"))
                if clock is None:
                    continue
                bin = clock[0]
                cycle = 24
                T = 2
            delta = min(abs(bin - c["bin"]), cycle - abs(bin - c["bin"]))
            counts[lid] += n * float(kernel(delta, T, c["kernel"])) / T
            if bin == c["bin"]:
                raw[lid] += n
        den = sum(
            calendar.monthrange(y, c["bin"] + 1)[1] if c["axis"] == "month" else 365 + calendar.isleap(y)
            for y in range(c["a"], c["b"] + 1)
        )
        weights = distances.copy()
        weights.data = kernel(weights.data, c["bandwidth"], c["kernel"]) / c["bandwidth"]
        temporal = float(kernel(0, 1, c["kernel"])) if c["axis"] == "year" else 1
        values = np.asarray(weights @ counts) * temporal * 100 / den
        expected.append({"config": c, "values": values.tolist(), "raw": raw[ids].tolist(), "den": den})
    fixture = ROOT / "results/frontend-golden.json"
    fixture.write_text(json.dumps(expected, separators=(",", ":")))
    subprocess.run(["node", str(ROOT / "validate_frontend.mjs")], check=True)


if __name__ == "__main__":
    main()
