"""Route through actual junctions and verify reuse of the saved sparse graph."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import numpy as np
from scipy.sparse import save_npz
from shapely import LineString

from reproduction.network import (
    bounded_distances,
    cached_distances,
    graph_fingerprint,
    load_distances,
    midpoint_graph,
)


class RoutingTests(unittest.TestCase):
    def test_route_follows_bends_and_excludes_nearby_disconnected_edges(self):
        # The two ends of the U are close across the gap. The route along it
        # is 25 + 50 + 25 m, exactly on the inclusive routing boundary.
        roads = [
            LineString([(0, 0), (0, 50)]),
            LineString([(0, 50), (50, 50)]),
            LineString([(50, 50), (50, 0)]),
            LineString([(1, 0), (1, 49)]),
            LineString([(50, 0), (60, 0)]),
        ]
        graph, offset = midpoint_graph(roads, [r.length for r in roads])
        dist = bounded_distances(graph, offset, 100, batch_size=2)
        self.assertEqual(dict(zip(dist[0].indices, dist[0].data)), {0: 0, 1: 50, 2: 100})
        self.assertEqual(dist[2, 4], 30, "Terminal piece uses its actual half length")
        self.assertEqual(dist[3].indices.tolist(), [3])
        np.testing.assert_array_equal(dist.toarray(), dist.T.toarray())

    def test_closed_loop_reaches_its_only_junction_once(self):
        loop = LineString([(0, 0), (3, 0), (3, 4), (0, 0)])
        tail = LineString([(0, 0), (0, -4)])
        graph, offset = midpoint_graph([loop, tail], [loop.length, tail.length])
        self.assertEqual(bounded_distances(graph, offset, 100)[0, 1], 8)

    def test_cache_rejects_stale_geometry_or_invalid_values(self):
        roads = [LineString([(0, 0), (50, 0)]), LineString([(50, 0), (80, 0)])]
        graph, offset = midpoint_graph(roads, [50, 30])
        key = graph_fingerprint([r.wkb for r in roads], 100)
        with TemporaryDirectory() as tmp:
            path = Path(tmp)
            saved = cached_distances(path, graph, offset, key, 100)
            self.assertEqual(load_distances(path, key, 2, 100)[1, 0], 40)
            with self.assertRaises(ValueError):
                load_distances(path, graph_fingerprint([r.wkb for r in reversed(roads)], 100), 2, 100)
            with self.assertRaises(ValueError):
                load_distances(path, key, 2, 75)
            for invalid in (np.nan, -1, 110, 0, 41):
                with self.subTest(distance=invalid):
                    saved.data[1] = invalid
                    save_npz(path / "distances.npz", saved)
                    with self.assertRaises(ValueError):
                        load_distances(path, key, 2, 100)
