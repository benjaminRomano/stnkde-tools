"""Midpoint routing on the noded street network, independent of the database."""

import hashlib
import json

import numpy as np
from scipy.sparse import csr_matrix, load_npz, save_npz, vstack
from scipy.sparse.csgraph import dijkstra

# Allow for floating-point noise from projected coordinates at the search radius.
ROUTE_TOLERANCE = 1e-8


def graph_fingerprint(wkb, radius):
    digest = hashlib.sha256()
    for geometry in wkb:
        digest.update(geometry)
    digest.update(f"|{float(radius)}|midpoint-v1".encode())
    return digest.hexdigest()


def midpoint_graph(geoms, lengths):
    """Connect each midpoint to its two junctions by half the actual line length."""
    endpoints = {}
    links = []
    for i, (geom, length) in enumerate(zip(geoms, lengths, strict=True)):
        if not np.isfinite(length) or length <= 0:
            raise ValueError("Expected positive, finite lixel lengths")
        # Independently computed substring endpoints can differ by a few ulps.
        # For a loop the two endpoints coincide. Duplicate sparse entries would
        # be *added*, doubling the distance to the junction.
        seen = set()
        for point in (geom.coords[0], geom.coords[-1]):
            key = tuple(round(v, 6) for v in point[:2])
            vertex = endpoints.setdefault(key, len(endpoints))
            if vertex not in seen:
                links.append((vertex, i, length / 2))
                seen.add(vertex)
    if not links:
        raise ValueError("Cannot route an empty graph")

    # Junctions precede midpoints so a lixel's zero-based index is always
    # its graph vertex minus offset. PostgreSQL vertex IDs start at one.
    offset = len(endpoints)
    vertices, indices, costs = zip(*links)
    size = offset + len(geoms)
    graph = csr_matrix((costs, (vertices, np.asarray(indices) + offset)), shape=(size, size))
    return graph + graph.T, offset


def bounded_distances(graph, offset, radius, batch_size=128):
    """Keep only reachable midpoints, including explicit zero-distance self paths."""
    n = graph.shape[0] - offset
    blocks = []
    for start in range(0, n, batch_size):
        sources = offset + np.arange(start, min(start + batch_size, n))
        result = dijkstra(graph, directed=False, indices=sources, limit=radius + ROUTE_TOLERANCE)
        # Converting the dense result directly to CSR would retain infinities
        # for unreachable targets and lose the zero-distance diagonal.
        midpoints = result[:, offset:]
        row, col = np.nonzero(np.isfinite(midpoints))
        blocks.append(csr_matrix((midpoints[row, col], (row, col)), shape=midpoints.shape))
    return vstack(blocks, format="csr")


def load_distances(directory, fingerprint, n, radius):
    """Require the same ordered geometry and radius for every consumer of the cache."""
    meta = json.loads((directory / "distances.metadata.json").read_text())
    if (meta["graph_sha256"], meta["lixels"], meta["radius_m"]) != (fingerprint, n, radius):
        raise ValueError("Cached distances belong to a different graph or radius")
    dist = load_npz(directory / "distances.npz").tocsr()
    if (
        dist.shape != (n, n)
        or not np.isfinite(dist.data).all()
        or np.any((dist.data < 0) | (dist.data > radius + ROUTE_TOLERANCE))
    ):
        raise ValueError("Invalid cached network distances")
    zero_rows = np.repeat(np.arange(n), np.diff(dist.indptr))[dist.data == 0]
    zero_cols = dist.indices[dist.data == 0]
    if not np.array_equal(zero_rows, np.arange(n)) or not np.array_equal(zero_rows, zero_cols):
        raise ValueError("Expected a zero-distance path for each lixel")
    if abs(dist - dist.T).max() > ROUTE_TOLERANCE:
        raise ValueError("An undirected route must have the same distance in both directions")
    return dist


def cached_distances(directory, graph, offset, fingerprint, radius):
    n = graph.shape[0] - offset
    metadata = directory / "distances.metadata.json"
    if metadata.exists() and (directory / "distances.npz").exists():
        if json.loads(metadata.read_text())["graph_sha256"] == fingerprint:
            return load_distances(directory, fingerprint, n, radius)
    dist = bounded_distances(graph, offset, radius)
    save_npz(directory / "distances.npz", dist)
    metadata.write_text(
        json.dumps({"graph_sha256": fingerprint, "radius_m": radius, "lixels": n}, indent=2)
    )
    return dist
