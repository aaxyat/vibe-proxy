#!/usr/bin/env python3
"""Regenerate assets/downloads.svg from GitHub release asset download counts.

Displayed count = BASELINE + (asset downloads now - base_total at adoption).

Every install is counted by GitHub itself: install.sh and `vibe-proxy update`
download a release tarball, so the asset `download_count` IS the download
telemetry — no phone-home, no user data, nothing else leaves the machine.
BASELINE covers installs from before tracking existed.

Reads/writes:
  assets/downloads-state.json  (base_total snapshot; written once at adoption)
  assets/downloads.svg         (flat-square badge, shields-style)
"""

import json
import os
import re
import sys
import urllib.request

REPO = os.environ.get("GITHUB_REPOSITORY", "aaxyat/vibe-proxy")
TOKEN = os.environ.get("GITHUB_TOKEN")
BASELINE = 0
STATE_PATH = "assets/downloads-state.json"
SVG_PATH = "assets/downloads.svg"
LABEL = "downloads"
VALUE_COLOR = "#007EC6"

# Verdana 11px-ish per-char widths, good enough for a badge.
NARROW = set("iljtIf.,:;'!|()[]{}")
WIDE = set("mwMW@")


def text_w(s: str) -> float:
    w = 0.0
    for ch in s:
        if ch == " ":
            w += 3.9
        elif ch in NARROW:
            w += 4.0
        elif ch in WIDE:
            w += 9.7
        elif ch.isdigit():
            w += 6.9
        elif ch.isupper():
            w += 8.2
        else:
            w += 7.0
    return w


def api_all(path: str) -> list:
    url = f"https://api.github.com{path}"
    out = []
    while url:
        req = urllib.request.Request(
            url,
            headers={
                "Accept": "application/vnd.github+json",
                "User-Agent": "downloads-badge",
                **({"Authorization": f"Bearer {TOKEN}"} if TOKEN else {}),
            },
        )
        with urllib.request.urlopen(req, timeout=30) as r:
            out.extend(json.load(r))
            m = re.search(r'<([^>]+)>;\s*rel="next"', r.headers.get("Link", ""))
            url = m.group(1) if m else None
    return out


def total_downloads() -> int:
    total = 0
    for rel in api_all(f"/repos/{REPO}/releases?per_page=100"):
        total += sum(a.get("download_count", 0) for a in rel.get("assets", []))
    return total


def render_svg(value: str) -> str:
    label_w = round(text_w(LABEL)) + 14
    value_w = round(text_w(value)) + 14
    total_w = label_w + value_w
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{total_w}" height="20" '
        f'role="img" aria-label="{LABEL}: {value}">\n'
        f'  <title>{LABEL}: {value}</title>\n'
        f'  <g shape-rendering="crispEdges">\n'
        f'    <rect width="{label_w}" height="20" fill="#555"/>\n'
        f'    <rect x="{label_w}" width="{value_w}" height="20" fill="{VALUE_COLOR}"/>\n'
        f'  </g>\n'
        f'  <g fill="#fff" font-family="Verdana,Geneva,DejaVu Sans,sans-serif" '
        f'font-size="11" text-anchor="middle">\n'
        f'    <text x="{label_w // 2}" y="14">{LABEL}</text>\n'
        f'    <text x="{label_w + value_w // 2}" y="14">{value}</text>\n'
        f'  </g>\n'
        f'</svg>\n'
    )


def main() -> None:
    os.makedirs(os.path.dirname(SVG_PATH), exist_ok=True)
    state = {}
    if os.path.exists(STATE_PATH):
        with open(STATE_PATH) as f:
            state = json.load(f)

    total = total_downloads()
    base_total = state.get("base_total")
    if base_total is None:  # first run: snapshot today as the adoption point
        base_total = total
        with open(STATE_PATH, "w") as f:
            json.dump({"base_total": base_total, "baseline": BASELINE}, f, indent=1)
            f.write("\n")

    count = BASELINE + max(0, total - base_total)
    value = f"{count:,}"
    with open(SVG_PATH, "w") as f:
        f.write(render_svg(value))
    print(f"downloads: {value} (baseline {BASELINE} + {total - base_total} new; total {total}, base {base_total})")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(f"error: {e}", file=sys.stderr)
        sys.exit(1)
