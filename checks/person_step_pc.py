"""Measure whether each step the dashboard asks a person to take says which PC it is for.

`checks/person-step-names-the-pc.toml` reads the Platforms table, and
`checks/last-run-card-names-the-pc.toml`, with `--last-run`, the Last run card.

Stdlib only: the checker runs it with the machine's Python, on the collector PC. What is
measured is the text the owner reads, from the live dashboard's `/api/snapshot`.
"""

from __future__ import annotations

import json
import platform
import sys
import urllib.request

SNAPSHOT_URL = "http://127.0.0.1:8002/api/snapshot"
MARKER = "a person's step:"


def steps(snapshot: dict) -> list[str]:
    """The text of each step the Platforms table asks a person to take."""
    reasons = [p.get("reason") or "" for p in snapshot.get("platforms", [])]
    return [r.partition(MARKER)[2] for r in reasons if MARKER in r]


def last_run_steps(snapshot: dict) -> list[str]:
    """The text of each step the Last run card asks a person to take."""
    errors = (snapshot.get("lastRun") or {}).get("errors") or []
    return [e.partition(MARKER)[2] for e in errors if MARKER in e]


def unnamed(found: list[str], host: str) -> list[str]:
    return [step for step in found if host.lower() not in step.lower()]


def main() -> int:
    read = last_run_steps if "--last-run" in sys.argv[1:] else steps
    with urllib.request.urlopen(SNAPSHOT_URL, timeout=120) as res:
        found = read(json.load(res))
    print(f"steps = {len(found)}")
    print(f"unnamed = {len(unnamed(found, platform.node()))}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
