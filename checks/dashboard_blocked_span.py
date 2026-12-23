"""Measure `checks/dashboard-shows-blocked.toml`: is every blocked platform flagged?

Stdlib only: the checker runs it with the machine's Python. The truth is the collector's
`throttle_state`, read through the `db` container; the claim is the live dashboard's
`/api/snapshot`, reached through devkit's gateway on the project's app port.
"""

from __future__ import annotations

import json
import subprocess
import sys
import urllib.request

SNAPSHOT_URL = "http://127.0.0.1:8002/api/snapshot"
BLOCKED_SQL = "select platform from throttle_state where blocked_until > now()"
PSQL = [
    "docker",
    "exec",
    "-i",
    "social-scraper-db-1",
    "psql",
    "-U",
    "social_scraper",
    "-d",
    "social_scraper",
    "-A",
    "-t",
    "-c",
    BLOCKED_SQL,
]


def blocked_platforms(psql_output: str) -> set[str]:
    return {line.strip() for line in psql_output.splitlines() if line.strip()}


def flagged_platforms(snapshot: dict) -> set[str]:
    return {p["platform"] for p in snapshot.get("platforms", []) if p.get("blocked")}


def main() -> int:
    out = subprocess.run(PSQL, capture_output=True, text=True, check=True, timeout=60).stdout
    blocked = blocked_platforms(out)
    with urllib.request.urlopen(SNAPSHOT_URL, timeout=120) as res:  # noqa: S310 - fixed localhost URL
        snapshot = json.load(res)
    print(f"blocked = {len(blocked)}")
    print(f"unflagged = {len(blocked - flagged_platforms(snapshot))}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
