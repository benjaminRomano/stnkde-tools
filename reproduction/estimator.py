"""Network and space-time estimators. Rows are lixels and columns are calendar bins."""

import numpy as np
from scipy.sparse import csr_matrix

H = 100.0  # maximum routed distance and spatial bandwidth, in metres
AXES = {"year": (list(range(2012, 2018)), 1, False), "hour": (list(range(24)), 2, True)}
ASSIGNMENT = {"baseline": "bbox", "formula": "bbox", "corrected": "exact", "paper": "exact"}


def kernel(distance, bandwidth, kind="epanechnikov"):
    """Dimensionless compact kernel. Each axis applies its own 1/bandwidth factor."""
    if not np.isfinite(bandwidth) or bandwidth <= 0:
        raise ValueError("Bandwidth must be finite and positive")
    distance = np.asarray(distance, dtype=float)
    if not np.isfinite(distance).all():
        raise ValueError("Distances must be finite")
    base = np.maximum(0.0, 1.0 - (distance / bandwidth) ** 2)
    if kind == "epanechnikov":
        return 0.75 * base
    if kind == "quartic":
        return 0.9375 * base**2
    raise ValueError(f"Unknown kernel {kind!r}")


def spatial_matrix(dist, kind="epanechnikov", include_self=True, *, bandwidth=H):
    """Weight reachable midpoints, including each lixel's own zero-distance path."""
    if dist.shape[0] != dist.shape[1]:
        raise ValueError("Expected a square matrix of midpoint distances")
    if bandwidth > H:
        raise ValueError("Spatial bandwidth exceeds the routed radius")
    # Missing sparse entries mean unreachable. A constructor may also have dropped
    # zeroes on the diagonal, so restore self weights explicitly after weighting.
    weights = csr_matrix(dist, dtype=float, copy=True)
    if np.any(weights.data < 0):
        raise ValueError("Network distances cannot be negative")
    weights.data = kernel(weights.data, bandwidth, kind) / bandwidth
    weights.setdiag(kernel(0, bandwidth, kind) / bandwidth if include_self else 0)
    weights.eliminate_zeros()
    return weights


def time_matrix(bins, bandwidth, cyclic, kind="epanechnikov"):
    """Use actual calendar coordinates. Only the hourly axis wraps at midnight."""
    times = np.asarray(bins, dtype=float)
    if times.ndim != 1 or len(np.unique(times)) != len(times):
        raise ValueError("Expected a one-dimensional sequence of distinct bins")
    if cyclic and np.any((times < 0) | (times >= 24)):
        raise ValueError("Hourly bins must be in [0, 24)")
    delta = np.abs(times[:, None] - times[None, :])
    if cyclic:
        delta = np.minimum(delta, 24 - delta)
    return kernel(delta, bandwidth, kind) / bandwidth, delta


def legacy_calculation(counts, dist, bins, bandwidth, cyclic, formula_fixed=False):
    """Isolate the two historical arithmetic choices for the comparison report."""
    temporal, delta = time_matrix(bins, bandwidth, cyclic)
    if formula_fixed:
        output = spatial_matrix(dist, include_self=False) @ counts @ temporal
    else:
        # The old worker used network distance only to find neighbors. It then
        # passed *time* distance to both kernels, even for faraway neighbors.
        adjacent = csr_matrix(dist, dtype=float, copy=True)
        adjacent.data.fill(1)
        adjacent.setdiag(0)
        output = adjacent @ counts @ (temporal * kernel(delta, H) / H)

    # In both historical stages the source contributed only to its own time bin.
    output += counts * (0.75 / H) * (0.75 / bandwidth)
    return output


def estimate(dist, counts_by_axis):
    """Compute the four comparison stages and the pooled spatial field."""
    spatial = spatial_matrix(dist)
    quartic = spatial_matrix(dist, "quartic")
    arrays, metrics = {}, {}
    for axis, (bins, bandwidth, cyclic) in AXES.items():
        counts = counts_by_axis[axis]
        legacy, exact = counts["bbox"], counts["exact"]
        temporal, _ = time_matrix(bins, bandwidth, cyclic)
        biweight, _ = time_matrix(bins, bandwidth, cyclic, "quartic")
        # The product kernel is separable. Smooth along network rows first,
        # then across time columns, including adjacent hours on the source.
        full = {
            "baseline": legacy_calculation(legacy, dist, bins, bandwidth, cyclic),
            "formula": legacy_calculation(legacy, dist, bins, bandwidth, cyclic, True),
            "corrected": spatial @ exact @ temporal,
            "paper": quartic @ exact @ biweight,
        }
        # Preserve the original sparse export independently of the fields used
        # for like-for-like comparisons, profiles and display controls.
        stages = {s: v * (legacy > 0) if ASSIGNMENT[s] == "bbox" else v for s, v in full.items()}
        arrays[axis] = {"bins": bins, "counts": counts, "stages": stages, "full_stages": full}
        metrics[axis] = comparison_metrics(bins, counts, stages)

    # Annual counts include located collisions even if the time of day is unknown.
    pooled = counts_by_axis["year"]
    before = spatial @ pooled["bbox"].sum(axis=1)
    after = pooled["exact"].sum(axis=1)
    arrays["spatial"] = {
        "stages": {
            "baseline": before,
            "formula": before,
            "corrected": spatial @ after,
            "paper": quartic @ after,
        }
    }
    return arrays, metrics


def comparison_metrics(bins, counts, stages):
    baseline, target = stages["baseline"], stages["corrected"]
    total = float(baseline.sum())
    change = float(np.abs(target - baseline).sum())

    def top(values):
        # Break ties by row-major (lixel, bin) order on every NumPy version.
        n = max(1, int(values.size * 0.01))
        return set(np.argsort(-values.ravel(), kind="stable")[:n])

    before = top(baseline)
    return {
        "bins": bins,
        "legacy_count": int(counts["bbox"].sum()),
        "corrected_count": int(counts["exact"].sum()),
        "baseline_positive_cells": int(np.count_nonzero(baseline)),
        "corrected_positive_cells": int(np.count_nonzero(target)),
        "restored_positive_zero_count_cells": int(
            np.count_nonzero((target > 0) & (counts["exact"] == 0))
        ),
        "density_sum_change_percent": float((target.sum() / total - 1) * 100) if total else None,
        "sum_absolute_change": change,
        "relative_l1_change_percent": change / total * 100 if total else None,
        "formula_only_change_on_original_cells_percent": (
            float((stages["formula"].sum() / total - 1) * 100) if total else None
        ),
        "top_one_percent_overlap_percent": (
            100 * len(before & top(target)) / len(before) if total else None
        ),
        "note": "Sum of sampled cell densities is a comparison statistic, not a probability or an integrated network mass.",
    }
