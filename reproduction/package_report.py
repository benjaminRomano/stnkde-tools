"""Embed the paper figures, computed fields and provenance in the report."""

import base64
import json
import mimetypes
from pathlib import Path

if __package__:
    from .bundle import bundle
else:
    from bundle import bundle

ROOT = Path(__file__).resolve().parent
PUBLIC = ROOT / "site/public"


def data_url(name):
    path = PUBLIC / name
    content = base64.b64encode(path.read_bytes()).decode()
    return f"data:{mimetypes.guess_type(path)[0]};base64,{content}"


def main():
    # Include the exact set of viewer assets. A missing map should fail the
    # build here instead of producing a broken offline zoom or download.
    assets = ["paper/3-Im2.png", "paper/3-Im3.png", "paper/3-Im4.png", "paper/4-Im5.png"]
    for stage in ("baseline", "corrected"):
        assets.extend(f"figures/figure{i}-{stage}.png" for i in (2, 3, 4, 5))
        assets.extend(f"figures/figure{i}-{stage}.svg" for i in (2, 5))
        assets.append(f"figures/figure3-{stage}-network.png")

    profile = "figures/hourly-profile.png"
    bundle(
        ROOT / "site/dist",
        ROOT / "report.html",
        {
            "__STNKDE_ASSETS__": {name: data_url(name) for name in assets},
            "__STNKDE_DATA__": json.loads((PUBLIC / "data.json").read_text()),
            "__STNKDE_SUMMARY__": json.loads((PUBLIC / "summary.json").read_text()),
            "__STNKDE_PROFILE__": json.loads((PUBLIC / "profile.json").read_text()),
        },
        {profile: data_url(profile)},
    )


if __name__ == "__main__":
    main()
