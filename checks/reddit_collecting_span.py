"""Measure `checks/reddit-collects-again.toml`: is Reddit being stored, and unblocked?

Stdlib only: the checker runs it with the machine's Python. Both numbers come from the
collector's database, read through the `db` container.
"""

from __future__ import annotations

import subprocess
import sys

SQL = (
    "select"
    " (select count(*) from posts where platform = 'reddit'"
    "  and first_seen_at > now() - interval '24 hours'),"
    " (select count(*) from throttle_state where platform = 'reddit'"
    "  and blocked_until > now())"
)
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
    "-F",
    ",",
    "-c",
    SQL,
]


def measures(psql_output: str) -> dict[str, int]:
    """`"12,0"` -> the two measures, by name."""
    new_24h, blocked = (int(v) for v in psql_output.strip().split(","))
    return {"reddit_new_24h": new_24h, "reddit_blocked": min(blocked, 1)}


def main() -> int:
    out = subprocess.run(PSQL, capture_output=True, text=True, check=True, timeout=60).stdout
    for name, value in measures(out).items():
        print(f"{name} = {value}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
