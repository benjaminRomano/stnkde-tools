"""Modern, reproducible STNKDE reconstruction with isolated correction stages.

PostGIS nodes/splits roads and performs indexed event matching. SciPy computes
bounded shortest paths on an equivalent midpoint graph; pgRouting independently
validates the graph distances. All density stages share the same reconstructed
graph so numerical corrections can be isolated from topology changes.
"""

import ast
import csv
from contextlib import contextmanager
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import sys
import time
from types import SimpleNamespace

import numpy as np
import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb
from pyproj import Transformer
from scipy.sparse.csgraph import dijkstra
import shapely
from shapely.geometry import MultiLineString

ROOT = Path(__file__).resolve().parent
if not __package__:  # Also support running pipeline.py directly.
    sys.path.insert(0, str(ROOT.parent))

from reproduction.estimator import (
    ASSIGNMENT,
    AXES,
    H,
    estimate,
    legacy_calculation,
    # Preserve the original import paths for analysis notebooks.
    kernel as kernel,
    spatial_matrix as spatial_matrix,
    time_matrix as time_matrix,
)
from reproduction.network import ROUTE_TOLERANCE, cached_distances, graph_fingerprint, midpoint_graph

DATA = ROOT / "data"
RESULTS = ROOT / "results"
DSN = os.environ.get(
    "STNKDE_DSN", "host=127.0.0.1 port=55437 dbname=stnkde user=postgres password=stnkde-local-only"
)
SNAP = 100.0
BRIDGE = (-73.967, 40.7525, -73.951, 40.7655)
TRANSFORM = Transformer.from_crs(4326, 26918, always_xy=True)
TIMINGS = {}


@contextmanager
def phase(name):
    print(name, flush=True)
    start = time.perf_counter()
    yield
    TIMINGS[name] = round(time.perf_counter() - start, 4)
    print(name, TIMINGS[name], "seconds", flush=True)


def bridge_bounds():
    return (*TRANSFORM.transform(*BRIDGE[:2]), *TRANSFORM.transform(*BRIDGE[2:]))


def parse_time(value):
    """Keep records with an invalid clock time in annual and spatial counts."""
    try:
        hour, minute = map(int, value.split(":"))
    except (AttributeError, ValueError):
        return None
    if 0 <= hour < 24 and 0 <= minute < 60:
        return hour, minute
    return None


def event_row(record):
    date = datetime.fromisoformat(record["crash_date"])
    clock = parse_time(record.get("crash_time"))
    occurred = date.replace(hour=clock[0], minute=clock[1]) if clock else None
    hour = clock[0] if clock else None
    geom = None
    try:
        lon, lat = float(record["longitude"]), float(record["latitude"])
    except (KeyError, TypeError, ValueError):
        quality = "missing_coordinates"
    else:
        if not (-74.03 <= lon <= -73.9 and 40.69 <= lat <= 40.91):
            quality = "outside_study_region"
        else:
            x, y = TRANSFORM.transform(lon, lat)
            geom = f"SRID=26918;POINT({x} {y})"
            quality = "valid" if clock else "invalid_time"
    return int(record["collision_id"]), "events", occurred, date.year, hour, geom, quality


def copy_rows(conn, table, columns, rows):
    with conn.cursor().copy(f"COPY {table} ({columns}) FROM STDIN") as cp:
        for row in rows:
            cp.write_row(row)


def initialize(conn, schema="repro"):
    conn.execute("CREATE EXTENSION IF NOT EXISTS postgis; CREATE EXTENSION IF NOT EXISTS pgrouting")
    identifier = sql.Identifier(schema)
    conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(identifier))
    conn.execute(sql.SQL("SET search_path TO {},public").format(identifier))
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS dataset (
            id text PRIMARY KEY,
            kind text NOT NULL,
            hash text NOT NULL,
            source jsonb NOT NULL
        );
        CREATE TABLE IF NOT EXISTS raw_road (
            id bigint PRIMARY KEY,
            dataset_id text NOT NULL REFERENCES dataset,
            geom geometry(MultiLineString,26918) NOT NULL,
            attributes jsonb NOT NULL
        );
        CREATE TABLE IF NOT EXISTS event (
            id bigint PRIMARY KEY,
            dataset_id text NOT NULL REFERENCES dataset,
            occurred_at timestamp,
            year smallint NOT NULL,
            hour smallint CHECK (hour BETWEEN 0 AND 23),
            geom geometry(Point,26918),
            quality_status text NOT NULL
        );
        CREATE TABLE IF NOT EXISTS lixel_set (
            id int PRIMARY KEY,
            dataset_id text NOT NULL REFERENCES dataset,
            length_m double precision NOT NULL CHECK (length_m > 0),
            grid_m double precision NOT NULL CHECK (grid_m > 0),
            srid int NOT NULL,
            status text NOT NULL
        );
        CREATE TABLE IF NOT EXISTS analysis_run (
            id text PRIMARY KEY,
            lixel_set_id int NOT NULL REFERENCES lixel_set,
            event_dataset_id text NOT NULL REFERENCES dataset,
            parameters jsonb NOT NULL,
            status text NOT NULL
        );
        """
    )


def import_inputs(conn, data=DATA):
    manifest = json.loads((data / "sources.json").read_text())
    existing = dict(conn.execute("SELECT id,hash FROM dataset").fetchall())
    inputs = {"roads": "roads.json", "events": "crashes.csv"}
    for kind, file in inputs.items():
        actual = hashlib.sha256((data / file).read_bytes()).hexdigest()
        if actual != manifest["files"][file]["sha256"]:
            raise ValueError(f"{file} differs from its recorded checksum")
        if kind in existing and existing[kind] != actual:
            raise ValueError("Database inputs differ: use a fresh database for a new reconstruction")
    if existing:
        if existing.keys() != inputs.keys():
            raise ValueError("Incomplete dataset registration")
        return
    for kind, file in inputs.items():
        conn.execute(
            "INSERT INTO dataset VALUES (%s,%s,%s,%s)",
            (
                kind,
                kind,
                manifest["files"][file]["sha256"],
                Jsonb(manifest["roads" if kind == "roads" else "crashes"]),
            ),
        )
    roads = json.loads((data / "roads.json").read_text())
    if roads["spatialReference"]["wkid"] != 26918:
        raise ValueError("Road coordinates must be projected to EPSG:26918")

    def road_rows():
        for f in roads["features"]:
            paths = [p for p in f["geometry"]["paths"] if len(p) > 1]
            if not paths:
                raise ValueError("Road without a valid path")
            geom = "SRID=26918;" + MultiLineString(paths).wkt
            yield f["attributes"]["OBJECTID"], "roads", geom, Jsonb(f["attributes"])

    copy_rows(conn, "raw_road", "id,dataset_id,geom,attributes", road_rows())

    with (data / "crashes.csv").open(newline="") as f:
        copy_rows(
            conn,
            "event",
            "id,dataset_id,occurred_at,year,hour,geom,quality_status",
            map(event_row, csv.DictReader(f)),
        )
    conn.execute(
        "CREATE INDEX raw_road_geom_idx ON raw_road USING gist(geom); CREATE INDEX event_geom_idx ON event USING gist(geom)"
    )


def table_exists(conn, name):
    return (
        conn.execute("SELECT to_regclass(current_schema() || '.' || %s)", (name,)).fetchone()[0]
        is not None
    )


def create_lixels(conn):
    if table_exists(conn, "lixel"):
        return
    conn.execute("INSERT INTO lixel_set VALUES (1,'roads',50,1,26918,'building')")
    # All stages use the same snapped, noded lines. Stable IDs keep the
    # rows of the sparse routing matrix aligned with the database.
    conn.execute(
        """
        CREATE TABLE base_edge AS
        SELECT row_number() OVER (ORDER BY ST_AsEWKB(g))::int AS id,
               g::geometry(LineString,26918) AS geom,
               ST_Length(g) AS length
        FROM (
            SELECT (ST_Dump(ST_Node(ST_CollectionExtract(
                ST_Collect(ST_SnapToGrid(geom, 1.0)), 2
            )))).geom AS g
            FROM raw_road
        ) q
        WHERE ST_Length(g) > 0.001;
        ALTER TABLE base_edge ADD PRIMARY KEY (id);

        -- Keep the last piece at its actual length instead of stretching
        -- every piece of a road to fit an integer number of segments.
        CREATE TABLE lixel AS
        SELECT row_number() OVER (ORDER BY e.id, i)::int AS id,
               1::int AS lixel_set_id,
               e.id AS base_edge_id,
               ST_LineSubstring(e.geom, i * 50.0 / e.length,
                                LEAST((i + 1) * 50.0 / e.length, 1.0))::geometry(LineString,26918) AS geom
        FROM base_edge e
        CROSS JOIN LATERAL generate_series(0, ceil(e.length / 50.0)::int - 1) i;

        ALTER TABLE lixel
            ADD PRIMARY KEY (id),
            ADD UNIQUE (lixel_set_id, id),
            ADD FOREIGN KEY (lixel_set_id) REFERENCES lixel_set,
            ADD FOREIGN KEY (base_edge_id) REFERENCES base_edge,
            ADD COLUMN length double precision,
            ADD COLUMN midpoint geometry(Point,26918);
        UPDATE lixel SET length = ST_Length(geom), midpoint = ST_LineInterpolatePoint(geom, 0.5);
        ALTER TABLE lixel
            ALTER COLUMN geom SET NOT NULL,
            ALTER COLUMN length SET NOT NULL,
            ADD CHECK (length > 0 AND length <= 50.00001);
        CREATE INDEX lixel_geom_idx ON lixel USING gist(geom);
        CREATE INDEX lixel_midpoint_idx ON lixel USING gist(midpoint);
        UPDATE lixel_set SET status = 'complete' WHERE id = 1;
        ANALYZE lixel;
        """
    )


def assign_events(conn):
    if table_exists(conn, "assignment"):
        return
    conn.execute(
        """
        CREATE TABLE assignment (
            event_id bigint NOT NULL REFERENCES event,
            lixel_set_id int NOT NULL,
            method text NOT NULL CHECK (method IN ('bbox', 'exact')),
            lixel_id int NOT NULL,
            snap_distance double precision NOT NULL CHECK (snap_distance >= 0),
            fraction double precision NOT NULL CHECK (fraction BETWEEN 0 AND 1),
            accepted boolean NOT NULL,
            PRIMARY KEY (event_id, lixel_set_id, method),
            FOREIGN KEY (lixel_set_id, lixel_id) REFERENCES lixel(lixel_set_id, id)
        )
        """
    )
    # The historical match ranks bounding boxes. The corrected match ranks
    # actual geometries and records rejected matches for quality accounting.
    # In both cases the smaller lixel ID wins a tie at a shared endpoint.
    for method, operator in [("bbox", "<#>"), ("exact", "<->")]:
        with phase("assignment_" + method):
            conn.execute(
                f"""
                INSERT INTO assignment
                SELECT e.id, 1, %s, l.id,
                       ST_Distance(e.geom, l.geom), ST_LineLocatePoint(l.geom, e.geom),
                       CASE WHEN %s = 'bbox' THEN true ELSE ST_DWithin(e.geom, l.geom, %s) END
                FROM event e
                CROSS JOIN LATERAL (
                    SELECT id, geom FROM lixel ORDER BY geom {operator} e.geom, id LIMIT 1
                ) l
                WHERE e.geom IS NOT NULL
                """,
                (method, method, SNAP),
            )
    conn.execute("CREATE INDEX assignment_lixel_idx ON assignment(method,lixel_id); ANALYZE assignment")


def load_geometry(conn):
    rows = conn.execute("SELECT id,ST_AsBinary(geom),length FROM lixel ORDER BY id").fetchall()
    if any(row[0] != i for i, row in enumerate(rows, start=1)):
        raise ValueError("Expected contiguous one-based lixel IDs")
    return rows, [shapely.from_wkb(bytes(r[1])) for r in rows]


def build_distances(conn, rows, geoms, directory=RESULTS):
    graph, offset = midpoint_graph(geoms, (r[2] for r in rows))
    fingerprint = graph_fingerprint((r[1] for r in rows), H)
    dist = cached_distances(directory, graph, offset, fingerprint, H)

    # Each route edge is bidirectional. Store only its junction-to-midpoint
    # direction and supply the same cost in reverse to pgRouting.
    if not table_exists(conn, "route_edge"):
        conn.execute(
            """CREATE TABLE route_edge(
            id bigint PRIMARY KEY, source bigint NOT NULL, target bigint NOT NULL,
            cost double precision NOT NULL CHECK(cost>0),
            reverse_cost double precision NOT NULL CHECK(reverse_cost>0)
        )"""
        )
        edges = graph[:offset].tocoo()
        copy_rows(
            conn,
            "route_edge",
            "id,source,target,cost,reverse_cost",
            (
                (i, int(a) + 1, int(b) + 1, float(w), float(w))
                for i, (a, b, w) in enumerate(zip(edges.row, edges.col, edges.data), start=1)
            ),
        )
    if not table_exists(conn, "distance"):
        conn.execute(
            """CREATE TABLE distance(
            lixel_set_id int NOT NULL, source_edge int NOT NULL, target_edge int NOT NULL,
            distance double precision NOT NULL CHECK(distance>=0 AND distance<=100.00001),
            PRIMARY KEY(lixel_set_id,source_edge,target_edge), CHECK(source_edge<target_edge),
            FOREIGN KEY(lixel_set_id,source_edge) REFERENCES lixel(lixel_set_id,id),
            FOREIGN KEY(lixel_set_id,target_edge) REFERENCES lixel(lixel_set_id,id)
        );
        CREATE INDEX distance_target_idx ON distance(lixel_set_id,target_edge)"""
        )
        pairs = dist.tocoo()
        copy_rows(
            conn,
            "distance",
            "lixel_set_id,source_edge,target_edge,distance",
            (
                (1, int(a) + 1, int(b) + 1, float(d))
                for a, b, d in zip(pairs.row, pairs.col, pairs.data)
                if a < b
            ),
        )
    return dist, graph, offset


def counts_for(conn, n, axis):
    bins, _, _ = AXES[axis]
    positions = {value: i for i, value in enumerate(bins)}
    counts = {method: np.zeros((n, len(bins))) for method in ("bbox", "exact")}
    # A missing hour excludes a crash only from the hourly run. Empty calendar
    # bins retain their original positions so gaps never shorten time distances.
    for method, edge, value, count in conn.execute(
        f"""
        SELECT a.method,a.lixel_id,e.{axis},count(*)
        FROM assignment a JOIN event e ON e.id=a.event_id
        WHERE a.accepted AND e.{axis} IS NOT NULL
        GROUP BY a.method,a.lixel_id,e.{axis}
    """
    ):
        if value not in positions:
            raise ValueError(f"Unexpected {axis} {value} outside the study window")
        counts[method][edge - 1, positions[value]] = count
    return counts


def calculate(conn, dist):
    counts = {axis: counts_for(conn, dist.shape[0], axis) for axis in AXES}
    return estimate(dist, counts)


def validate_routes(conn, dist, graph, offset):
    # Match all reachable midpoint results for a deterministic, evenly spaced sample.
    n = dist.shape[0]
    sample = np.unique(np.linspace(0, n - 1, 24, dtype=int))
    starts = (offset + sample + 1).tolist()
    t = time.perf_counter()
    returned = conn.execute(
        "SELECT start_vid,node,agg_cost FROM pgr_drivingDistance('SELECT id,source,target,cost,reverse_cost FROM route_edge',%s::bigint[],%s,directed:=false,equicost:=false)",
        (starts, H + ROUTE_TOLERANCE),
    ).fetchall()
    routing_time = time.perf_counter() - t
    observed = {}
    for start, node, cost in returned:
        if node > offset:
            observed[(start - offset - 1, node - offset - 1)] = cost
    expected = {
        (int(i), int(j)): float(v)
        for i in sample
        for j, v in zip(dist.getrow(i).indices, dist.getrow(i).data)
    }
    if observed.keys() != expected.keys():
        print(
            "route mismatch",
            len(observed),
            len(expected),
            "missing",
            [(k, expected[k]) for k in list(expected.keys() - observed.keys())[:15]],
            "extra",
            [(k, observed[k]) for k in list(observed.keys() - expected.keys())[:15]],
            flush=True,
        )
        raise AssertionError("pgRouting reachable midpoint set disagrees with SciPy")
    errors = [abs(observed[k] - v) for k, v in expected.items()]
    if max(errors, default=0) > 1e-7:
        raise AssertionError("pgRouting distance disagreement")
    t = time.perf_counter()
    dijkstra(graph, directed=False, indices=offset + sample, limit=H + ROUTE_TOLERANCE)
    scipy_time = time.perf_counter() - t
    return {
        "sources": len(sample),
        "midpoint_distances": len(expected),
        "max_error_m": max(errors, default=0),
        "pgrouting_batch_seconds": routing_time,
        "scipy_batch_seconds": scipy_time,
        "scope": "same bounded driving-distance workload; excludes graph construction and import",
    }


def validate_original(dist):
    # Load just the historical functions. Its CLI imports Python 2 dependencies
    # and opens a database, neither of which is needed for arithmetic parity.
    path = ROOT.parent / "compute_arixel_densities.py"
    tree = ast.parse(path.read_text())
    ns = {}
    exec(
        compile(
            ast.Module(body=[x for x in tree.body if isinstance(x, ast.FunctionDef)], type_ignores=[]),
            str(path),
            "exec",
        ),
        ns,
    )

    class SQL(str):
        def format(self, *args):
            return SQL(super().format(*args))

    class Cursor:
        def execute(self, q, p=None):
            self.p = p

        def fetchall(self):
            if self.p is None:
                return [(i + 1,) for i in range(24)]
            source = self.p["edge_id"] - 1
            r = dist.getrow(source)
            return [(int(i + 1), float(v)) for i, v in zip(r.indices, r.data) if i != source]

    cur = Cursor()
    ns["sql"] = SimpleNamespace(SQL=SQL, Identifier=str)
    ns["psycopg2"] = SimpleNamespace(connect=lambda _: SimpleNamespace(cursor=lambda: cur))
    n = dist.shape[0]
    counts = np.zeros((n, 24))
    bucket = []
    for j, i in enumerate(np.unique(np.linspace(0, n - 1, 64, dtype=int))):
        hour = j % 24
        count = j % 7 + 1
        counts[i, hour] = count
        bucket.append((hour + 1, int(i + 1), count))
    original = ns["compute_arixel_densities_bucket"]("mock", bucket, "h", 50, 100, 2)
    optimized = legacy_calculation(counts, dist, list(range(24)), 2, True)
    expected = np.zeros_like(counts)
    for (bin_id, edge_id), value in original.items():
        expected[edge_id - 1, bin_id - 1] = value
    error = float(np.max(np.abs(expected - optimized)))
    if error > 1e-12:
        raise AssertionError("Optimized baseline does not match original worker")
    return {
        "sample_sources": len(bucket),
        "max_absolute_error": error,
        "checks": "Original unmodified arixel worker, mocked neighbor retrieval, same graph distances, full 24-hour axis before output mask.",
    }


def persist_results(conn, arrays):
    conn.execute(
        """CREATE TABLE IF NOT EXISTS density(
        run_id text NOT NULL REFERENCES analysis_run,
        lixel_set_id int NOT NULL, lixel_id int NOT NULL, bin int NOT NULL,
        density double precision NOT NULL CHECK(density>=0 AND density<'Infinity'::float8),
        count int NOT NULL CHECK(count>=0),
        PRIMARY KEY(run_id,lixel_set_id,lixel_id,bin),
        FOREIGN KEY(lixel_set_id,lixel_id) REFERENCES lixel(lixel_set_id,id)
    )"""
    )
    for axis, (bins, bandwidth, _) in AXES.items():
        for stage, values in arrays[axis]["stages"].items():
            run_id = f"{axis}-{stage}"
            method = ASSIGNMENT[stage]
            parameters = {
                "axis": axis,
                "stage": stage,
                "spatial_bandwidth_m": H,
                "temporal_bandwidth": bandwidth,
                "kernel": "quartic" if stage == "paper" else "epanechnikov",
                "algorithm_version": "reconstruction-1",
                "snap_limit_m": SNAP if method == "exact" else None,
            }
            existing = conn.execute(
                "SELECT parameters,status FROM analysis_run WHERE id=%s", (run_id,)
            ).fetchone()
            if existing:
                if existing != (parameters, "complete"):
                    raise ValueError(f"Cannot resume incompatible or incomplete run {run_id}")
                continue
            conn.execute(
                "INSERT INTO analysis_run VALUES (%s,1,'events',%s,'building')",
                (run_id, Jsonb(parameters)),
            )
            counts = arrays[axis]["counts"][method]
            # Positive density and positive observations are independent. Keep
            # both, including smoothed neighbors with no events of their own.
            active = np.nonzero((values > 0) | (counts > 0))
            copy_rows(
                conn,
                "density",
                "run_id,lixel_set_id,lixel_id,bin,density,count",
                (
                    (run_id, 1, int(i) + 1, bins[j], float(values[i, j]), int(counts[i, j]))
                    for i, j in zip(*active)
                ),
            )
            conn.execute("UPDATE analysis_run SET status='complete' WHERE id=%s", (run_id,))


def export(conn, rows, geoms, arrays, metrics, validation):
    box = bridge_bounds()
    indices = np.flatnonzero(shapely.intersects(geoms, shapely.box(*box)))
    # Recenter projected coordinates to prevent WebGL floating-point artifacts.
    origin = [(box[0] + box[2]) / 2, (box[1] + box[3]) / 2]

    def compact(g):
        return [[round(x - origin[0], 2), round(y - origin[1], 2)] for x, y, *_ in g.coords]

    features = [
        {"id": int(rows[i][0]), "xy": compact(geoms[i]), "length": round(rows[i][2], 3)} for i in indices
    ]
    payload = {
        "origin": origin,
        "srid": 26918,
        "bbox_lonlat": BRIDGE,
        "lixels": features,
        "year": {},
        "hour": {},
        "spatial": {},
        "metrics": metrics,
    }
    for axis in ["year", "hour"]:
        payload[axis] = {
            "bins": arrays[axis]["bins"],
            "stages": {s: np.round(v[indices].T, 7).tolist() for s, v in arrays[axis]["stages"].items()},
            "full_stages": {
                s: np.round(v[indices].T, 7).tolist() for s, v in arrays[axis]["full_stages"].items()
            },
            "counts": {s: c[indices].T.astype(int).tolist() for s, c in arrays[axis]["counts"].items()},
        }
    payload["spatial"] = {
        s: np.round(v[indices], 7).tolist() for s, v in arrays["spatial"]["stages"].items()
    }
    quality = dict(
        conn.execute("SELECT quality_status,count(*) FROM event GROUP BY quality_status").fetchall()
    )
    assigned = conn.execute(
        "SELECT count(*) FILTER(WHERE b.lixel_id!=e.lixel_id),count(*) FILTER(WHERE NOT e.accepted),max(e.snap_distance) FROM assignment b JOIN assignment e USING(event_id,lixel_set_id) WHERE b.method='bbox' AND e.method='exact'"
    ).fetchone()
    sources = json.loads((DATA / "sources.json").read_text())
    if (DATA / "context_sources.json").exists():
        sources["context_roads"] = json.loads((DATA / "context_sources.json").read_text())
    versions = conn.execute("SELECT version(),postgis_full_version(),pgr_version()").fetchone()
    summary = {
        "paper": {
            "title": "Visualizing Traffic Accident Hotspots Based on Spatial-Temporal Network Kernel Density Estimation (Demo Paper)",
            "authors": ["Benjamin Romano", "Zhe Jiang"],
            "doi": "10.1145/3139958.3139981",
            "reported_crashes_approx": 195000,
            "lixel_length_m": 50,
            "spatial_bandwidth_m": 100,
            "annual_temporal_bandwidth": 1,
            "hourly_temporal_bandwidth": 2,
        },
        "sources": sources,
        "versions": dict(zip(["postgres", "postgis", "pgrouting"], versions)),
        "quality": quality,
        "lixels": len(rows),
        "bridge_lixels": len(indices),
        "base_edges": conn.execute("SELECT count(*) FROM base_edge").fetchone()[0],
        "assignment_changes": {
            "different_lixel": assigned[0],
            "rejected_over_100m": assigned[1],
            "maximum_nearest_distance_m": assigned[2],
        },
        "timings_seconds": TIMINGS,
        "timing_note": "Resumable execution: completed database phases and matching graph caches are reused. These timings are not a cold-start whole-pipeline benchmark.",
        "validation": validation,
        "metrics": metrics,
        "stage_definitions": {
            "baseline": "Repository arithmetic, bounding-box assignment, original sparse output mask; reconstructed common graph.",
            "formula": "Only the spatial argument is fixed; assignment, source-time handling, and output mask stay as baseline.",
            "corrected": "Spatial argument, source-lixel temporal smoothing and explicit complete time axes fixed; exact nearest-edge assignment with explicit 100 m quality threshold; original Epanechnikov kernel retained. Complete density field retained separately from the intentional event-bearing-only display policy.",
            "paper": "All correctness fixes plus true quartic/biweight kernels to match the paper prose; a separate modeling change.",
        },
        "limitations": [
            "No original 2017 shapefiles, QGIS project, camera, or classification breaks were supplied.",
            "Current historical records and current NYS roads are used.",
            "The paper end date is approximated as April 30, 2017.",
            "Current Manhattan roads contain many more separate features than the approximately 900 reported in the paper.",
            "Common graph uses deterministic planar noding on a 1 m precision grid, not the original order-sensitive topology insertion and 5 m splitting tolerance.",
            "Planar connectivity does not model grade-separated crossings, as in the original pipeline.",
            "Original bounding-box ties were unspecified; this baseline resolves ties by lixel ID.",
            "The paper did not specify planar KDE bandwidth or color-class breaks; their reconstruction is separately documented.",
            "Partial 2012 and 2017 coverage means raw annual values are not exposure-adjusted crash rates.",
        ],
    }
    (RESULTS / "summary.json").write_text(json.dumps(summary, indent=2, allow_nan=False))
    np.savez_compressed(
        RESULTS / "densities.npz",
        **{axis + "_" + s: v for axis in ["year", "hour"] for s, v in arrays[axis]["stages"].items()},
        spatial_baseline=arrays["spatial"]["stages"]["baseline"],
        spatial_corrected=arrays["spatial"]["stages"]["corrected"],
    )
    public = ROOT / "site" / "public"
    public.mkdir(parents=True, exist_ok=True)
    (public / "data.json").write_text(json.dumps(payload, separators=(",", ":"), allow_nan=False))
    (public / "summary.json").write_text(json.dumps(summary, indent=2))
    return summary


def run():
    TIMINGS.clear()
    RESULTS.mkdir(exist_ok=True)
    with psycopg.connect(DSN) as conn:
        initialize(conn)
        # Commit only at phase boundaries. A failed build never leaves a
        # half-filled table that could be mistaken for a completed phase.
        for step in (import_inputs, create_lixels, assign_events):
            with phase(step.__name__):
                step(conn)
            conn.commit()
        rows, geoms = load_geometry(conn)
        with phase("network_distances"):
            dist, graph, offset = build_distances(conn, rows, geoms)
        conn.commit()
        with phase("validate_routes"):
            routes = validate_routes(conn, dist, graph, offset)
        with phase("validate_repository_arithmetic"):
            original = validate_original(dist)
        with phase("compute_density_stages"):
            arrays, metrics = calculate(conn, dist)
        with phase("persist_results"):
            persist_results(conn, arrays)
        conn.commit()
        summary = export(
            conn, rows, geoms, arrays, metrics, {"routes": routes, "repository_arithmetic": original}
        )
        print(json.dumps(summary["metrics"], indent=2))
        return geoms, arrays


if __name__ == "__main__":
    run()
