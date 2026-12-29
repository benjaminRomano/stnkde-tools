"""Use the real frozen inputs offline, and a tiny transaction-scoped PostGIS schema on demand."""

import csv
from hashlib import sha256
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from uuid import uuid4

import numpy as np
import psycopg
import shapely

from reproduction import pipeline
from reproduction.bundle import bundle
from reproduction.estimator import spatial_matrix
from reproduction.network import graph_fingerprint, load_distances
from reproduction.validate_database import check_database

ROOT = Path(__file__).resolve().parents[1]


class FrozenDataTests(unittest.TestCase):
    def test_reconstruct_poster_from_saved_counts_and_geometry(self):
        poster = ROOT / "poster/data"
        metadata = json.loads((poster / "sources.json").read_text())
        path = poster / "poster-inputs.npz"
        self.assertEqual(sha256(path.read_bytes()).hexdigest(), metadata["sha256"])
        with np.load(path) as inputs:
            counts, reference = inputs["counts"], inputs["reference_density"]
            points, offsets = inputs["coordinates"], inputs["offsets"]
        wkb = (shapely.LineString(points[a:b]).wkb for a, b in zip(offsets, offsets[1:]))
        key = graph_fingerprint(wkb, 100)
        self.assertEqual(key, metadata["graph_sha256"])
        self.assertEqual(counts.sum(), metadata["accepted_crashes"])
        distances = load_distances(pipeline.RESULTS, key, len(counts), 100)
        np.testing.assert_allclose(spatial_matrix(distances) @ counts, reference, atol=1e-12, rtol=0)


class ReportTests(unittest.TestCase):
    def test_offline_bundle_preserves_nested_html_and_scripts(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "index.html").write_text(
                '<link rel="stylesheet" href="./app.css"><script type="module" src="./app.js"></script>'
            )
            (root / "app.css").write_text("body { color: navy }")
            (root / "app.js").write_text('const example = "</script>";')
            out = root / "report.html"
            story = "<script>let x = 3</script>"
            bundle(root, out, {"story": story})
            html = out.read_text()
            self.assertIn("<style>body { color: navy }</style>", html)
            binding = html.split("window.story=", 1)[1].split(";</script>", 1)[0]
            self.assertEqual(json.loads(binding), story)
            self.assertEqual(html.count("</script>"), 2)


def write_fixture(path):
    x, y = pipeline.TRANSFORM.transform(-73.96, 40.76)
    x, y = round(x), round(y)
    roads = {
        "spatialReference": {"wkid": 26918},
        "features": [{"attributes": {"OBJECTID": 1}, "geometry": {"paths": [[[x, y], [x + 80, y]]]}}],
    }
    (path / "roads.json").write_text(json.dumps(roads))
    with (path / "crashes.csv").open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["collision_id", "crash_date", "crash_time", "longitude", "latitude"])
        for i, clock in enumerate(["23:30", "12:61", "8:00", "0:30", "0:30"], 1):
            writer.writerow([i, "2015-04-01", clock, -73.96, 40.76 if i != 3 else ""])
    files = {
        name: {"sha256": sha256((path / name).read_bytes()).hexdigest()}
        for name in ("crashes.csv", "roads.json")
    }
    (path / "sources.json").write_text(json.dumps({"roads": {}, "crashes": {"rows": 5}, "files": files}))
    return x, y


@unittest.skipUnless(os.getenv("STNKDE_TEST_DSN"), "Set STNKDE_TEST_DSN for PostGIS and pgRouting")
class DatabaseTests(unittest.TestCase):
    def test_import_snap_route_smooth_and_resume(self):
        with TemporaryDirectory() as tmp, psycopg.connect(os.environ["STNKDE_TEST_DSN"]) as conn:
            with conn.transaction(force_rollback=True):
                schema = "test_" + uuid4().hex
                pipeline.initialize(conn, schema)
                path = Path(tmp)
                x, y = write_fixture(path)
                pipeline.import_inputs(conn, path)
                pipeline.create_lixels(conn)
                rows, geoms = pipeline.load_geometry(conn)
                self.assertEqual([r[2] for r in rows], [50, 30])
                # Use projected coordinates for exact ties and the snap-limit boundary.
                conn.execute(
                    """UPDATE event SET geom=ST_SetSRID(ST_MakePoint(%s,
                    %s + CASE WHEN id=4 THEN 100 ELSE 101 END),26918) WHERE id IN (4,5)""",
                    (float(x + 50), float(y)),
                )
                pipeline.assign_events(conn)
                self.assertEqual(
                    conn.execute(
                        """SELECT lixel_id,accepted FROM assignment
                    WHERE event_id IN (4,5) AND method='exact' ORDER BY event_id"""
                    ).fetchall(),
                    [(1, True), (1, False)],
                )

                dist, graph, offset = pipeline.build_distances(conn, rows, geoms, path)
                self.assertEqual(dist[0, 1], 40)
                self.assertEqual(
                    pipeline.validate_routes(conn, dist, graph, offset)["midpoint_distances"], 4
                )
                arrays, _ = pipeline.calculate(conn, dist)
                self.assertEqual(arrays["year"]["counts"]["exact"].sum(), 3)
                self.assertEqual(arrays["hour"]["counts"]["exact"].sum(), 2)
                self.assertEqual(arrays["hour"]["counts"]["bbox"].sum(), 3)
                self.assertAlmostEqual(
                    arrays["hour"]["stages"]["corrected"][1, 0],
                    0.75 * (1 - 0.4**2) * (0.75 + 0.5625) / 200,
                )

                pipeline.persist_results(conn, arrays)
                pipeline.persist_results(conn, arrays)
                report = check_database(conn, 5)
                self.assertTrue(report["zero_count_smoothing_preserved"])
                self.assertEqual(report["hour-corrected"]["raw_counts_conserved"], 2)
                conn.execute("DELETE FROM assignment WHERE method='exact'")
                with self.assertRaisesRegex(ValueError, "Missing assignment method"):
                    check_database(conn, 5)
                with (path / "crashes.csv").open("a") as stream:
                    stream.write("stale")
                with self.assertRaisesRegex(ValueError, "checksum"):
                    pipeline.import_inputs(conn, path)
            self.assertIsNone(conn.execute("SELECT to_regnamespace(%s)", (schema,)).fetchone()[0])
