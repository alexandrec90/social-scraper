"""Measure `checks/x-stays-unlocked.toml`: how long has X stayed in use since the login?

Stdlib only: the checker runs it with the machine's Python. Everything comes from the
collector's database, read through the `db` container: the signed-in page loads from
`request_log` (platform `x`; signed-out ones are `x_public` and do not count), the time of
the owner's last `login x` from `crawl_state`, and the lock from `throttle_state`.
"""

from __future__ import annotations

import json
import subprocess
import sys
from collections.abc import Sequence
from datetime import datetime
from typing import Any

DAY_S = 86_400.0
# The longest stretch without a load that still counts as use: a quiet day and the nights
# around it. Anything longer is X paused, skipped or switched off.
MAX_GAP_S = 2 * DAY_S
SQL = (
    "select json_build_object("
    "'pace', (select value from crawl_state where key = 'x:pace:x'),"
    "'loads', (select coalesce(json_agg(extract(epoch from at) order by at), '[]'::json)"
    " from request_log where platform = 'x' and ok),"
    "'locked', (select count(*) from throttle_state where platform = 'x'"
    " and reason like 'challenged%'))"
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
    "-c",
    SQL,
]


def days_in_use(login: float, loads: Sequence[float]) -> float:
    """Days from `login` to the last load, no stretch between loads counted for more than
    `MAX_GAP_S`. Nothing is counted after the last load."""
    total, previous = 0.0, login
    for at in sorted(at for at in loads if at >= login):
        total += min(at - previous, MAX_GAP_S)
        previous = at
    return total / DAY_S


def measures(psql_output: str) -> dict[str, float]:
    found: dict[str, Any] = json.loads(psql_output)
    pace = json.loads(found["pace"]) if found["pace"] else {}
    login = pace.get("login_at")
    days = days_in_use(datetime.fromisoformat(login).timestamp(), found["loads"]) if login else 0.0
    locked = bool(found["locked"] or pace.get("stopped"))
    return {"days_in_use": round(days, 2), "locked": int(locked)}


def main() -> int:
    out = subprocess.run(PSQL, capture_output=True, text=True, check=True, timeout=60).stdout
    for name, value in measures(out).items():
        print(f"{name} = {value}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
