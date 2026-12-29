"""Inline a Vite entry point and its data for use without a server or CDN."""

import json
import re

SCRIPT = re.compile(r'<script type="module"[^>]*src="([^"]+)"[^>]*></script>')
STYLE = re.compile(r'<link rel="stylesheet"[^>]*href="([^"]+)"[^>]*>')


def bundle(dist, output, data, images=None):
    html = (dist / "index.html").read_text()
    script, style = SCRIPT.search(html), STYLE.search(html)
    if not script or not style:
        raise ValueError("Expected a built application and stylesheet")

    js = (dist / script[1]).read_text()
    css = (dist / style[1]).read_text()
    for name, url in (images or {}).items():
        html = html.replace(name, url)

    # Embedded evidence can itself contain HTML. Escape '<' before inserting
    # JSON so a nested closing script tag cannot terminate the outer script.
    bindings = "".join(
        f"window.{key}="
        + json.dumps(value, separators=(",", ":"), allow_nan=False).replace("<", "\\u003c")
        + ";"
        for key, value in data.items()
    )
    code = js.replace("</script", "<\\/script")
    html = html.replace(style[0], f"<style>{css}</style>")
    html = html.replace(script[0], f'<script>{bindings}</script><script type="module">{code}</script>')
    output.write_text(html)
    print(f"Packaged {output.name} ({output.stat().st_size:,} bytes)")
