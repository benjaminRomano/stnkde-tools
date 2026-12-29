"""Data and plots used alongside the matched road maps in large_figures.py."""

import json

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.colors import LinearSegmentedColormap
import numpy as np
from scipy.ndimage import gaussian_filter
import shapely

if __package__:
    from .pipeline import RESULTS, ROOT, TRANSFORM, bridge_bounds
else:
    from pipeline import RESULTS, ROOT, TRANSFORM, bridge_bounds

OUT = ROOT / "site/public/figures"
CMAP = LinearSegmentedColormap.from_list(
    "paper", ["#2c7bb6", "#abd9e9", "#ffffbf", "#fdae61", "#d7191c"]
)


def planar_kde(conn):
    # The paper does not specify the background KDE. Approximate it on a 25 m
    # grid with a 500 m Gaussian. This layer never enters network routing.
    extent = (*TRANSFORM.transform(-74.028, 40.68), *TRANSFORM.transform(-73.905, 40.82))
    grid, bandwidth = 25, 500
    x, y = np.asarray(
        conn.execute("SELECT ST_X(geom),ST_Y(geom) FROM event WHERE geom IS NOT NULL").fetchall()
    ).T
    xe = np.arange(extent[0], extent[2] + grid, grid)
    ye = np.arange(extent[1], extent[3] + grid, grid)
    hist, _, _ = np.histogram2d(x, y, bins=[xe, ye])
    heat = gaussian_filter(hist, sigma=bandwidth / grid) / grid**2
    surface = dict(heat=heat, x_edges=xe, y_edges=ye, bandwidth_m=bandwidth, grid_m=grid)
    np.savez_compressed(RESULTS / "planar_kde.npz", **surface)
    return surface


def hourly_profile(hour, selection):
    # The historical export omits every empty cell. Summing that sparse output
    # against the corrected full field changes the apparent peak hour.
    profile = {"coverage": "Full calculated field for both stages, before display filters."}
    for stage in ("baseline", "corrected"):
        totals = hour["full_stages"][stage][selection].sum(axis=0)
        morning = totals[8:11].sum()
        profile["bridge_hourly_sum_" + stage] = totals.tolist()
        profile[stage + "_peak_hour"] = int(totals.argmax()) if totals.any() else None
        profile[stage + "_evening_15_17_vs_morning_8_10"] = (
            float(totals[15:18].sum() / morning) if morning else None
        )
    profile["interpretation"] = (
        "Sum of sampled densities in the reconstructed bridge viewport. No adjustment for traffic exposure."
    )
    return profile


def plot_profile(hour, geoms):
    selection = shapely.intersects(geoms, shapely.box(*bridge_bounds()))
    profile = hourly_profile(hour, selection)
    fig, ax = plt.subplots(figsize=(9, 3.5))
    for stage, label, color in [
        ("baseline", "Repository baseline", "#6d8097"),
        ("corrected", "Corrected", "#1377ed"),
    ]:
        ax.plot(range(24), profile["bridge_hourly_sum_" + stage], label=label, color=color)
    ax.set(xticks=range(0, 24, 2), xlabel="Hour of day", ylabel="Sum of sampled lixel densities")
    ax.legend(frameon=False)
    ax.grid(axis="y", alpha=0.15)
    fig.tight_layout()
    fig.savefig(OUT / "hourly-profile.png", dpi=170)
    plt.close(fig)
    text = json.dumps(profile, indent=2, allow_nan=False)
    (RESULTS / "bridge_temporal_profile.json").write_text(text)
    (ROOT / "site/public/profile.json").write_text(text)
