"""Embed the network viewer and both evidence readers in one offline file."""

import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parent
if not __package__:
    sys.path.insert(0, str(ROOT.parent))

from reproduction.bundle import bundle


def main():
    bundle(
        ROOT / "site/dist",
        ROOT / "explorer.html",
        {
            "__REVISIT_DATA__": json.loads((ROOT / "results/explorer.json").read_text()),
            "__REVISIT_CHARTS__": json.loads((ROOT / "results/chart-data.json").read_text()),
            "__DECISION_HTML__": (ROOT / "decision-dashboard.html").read_text(),
            "__INVESTIGATION_HTML__": (ROOT / "investigation.html").read_text(),
        },
    )


if __name__ == "__main__":
    main()
