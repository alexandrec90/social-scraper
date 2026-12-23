"""Measure `checks/reddit-keeps-post-text.toml`: do opened Reddit posts keep their text, and
is Reddit read at the promised pace?

Stdlib only: the checker runs it with the machine's Python. Every number comes from the
collector's database over the last 24 hours, read through the `db` container: the page
loads from `request_log`, the texts from `posts` and `sports_posts`.
"""

from __future__ import annotations

import subprocess
import sys
import itertools

MIN_GAP_S = 15.0
# `[measure.posts_opened]`'s `min` in the .toml: fewer opens than this are not judged.
ENOUGH_OPENS = 30
LOADS_SQL = (
    "select extract(epoch from at), kind, coalesce(status, 0) from request_log"
    " where platform = 'reddit' and at > now() - interval '24 hours' order by at, id"
)
# The stock crawl stores in `posts`, the sports crawl in `sports_posts`; both open posts.
TEXTS_SQL = (
    "select count(*) from ("
    "select platform, kind, raw, body, first_seen_at from posts union all"
    " select platform, kind, raw, body, first_seen_at from sports_posts) p"
    " where platform = 'reddit' and kind = 'submission'"
    " and raw->>'is_self' = 'true' and coalesce(body, '') <> ''"
    " and first_seen_at > now() - interval '24 hours'"
)

Load = tuple[float, str, int]


def psql(sql: str) -> str:
    """`sql`'s rows, unaligned and comma-separated."""
    cmd = ["docker", "exec", "-i", "social-scraper-db-1", "psql", "-U", "social_scraper"]
    cmd += ["-d", "social_scraper", "-A", "-t", "-F", ",", "-c", sql]
    return subprocess.run(cmd, capture_output=True, text=True, check=True, timeout=60).stdout


def parse_loads(output: str) -> list[Load]:
    """`"<epoch>,<kind>,<status>"` lines -> page loads, oldest first."""
    rows = (line.split(",") for line in output.splitlines() if line.strip())
    return [(float(at), kind, int(status)) for at, kind, status in rows]


def most_opens_in_a_run(loads: list[Load]) -> int:
    """The most posts opened between one run's warm-up and the next's."""
    most = opens = 0
    for _, kind, _ in loads:
        if kind.startswith("warm_up"):
            opens = 0
        elif kind == "post":
            opens += 1
            most = max(most, opens)
    return most


def settled(loads: list[Load]) -> list[Load]:
    """`loads` without the opens at its end. A crawl logs each open as it happens and
    stores the text only once it has opened every post of that listing page, so only a
    later load of another kind shows that an open's text has had its chance to be stored."""
    end = len(loads)
    while end and loads[end - 1][1] == "post":
        end -= 1
    return loads[:end]


def measures(loads: list[Load], texts: int) -> dict[str, float]:
    """The check's values, by name. `texts` is how many new self posts have their text.

    The share without text is 0 until `ENOUGH_OPENS` posts were opened: the check waits
    only on `posts_opened`, and any other bound that is missed is red at once, so one post
    removed before it was opened would read as every text lost.
    """
    opened = sum(kind == "post" and status == 200 for _, kind, status in settled(loads))
    lost = max(opened - texts, 0)
    times = [at for at, _, _ in loads]
    return {
        "posts_opened": opened,
        "opened_without_text_pct": round(100 * lost / opened, 1) if opened >= ENOUGH_OPENS else 0,
        "most_opens_in_a_run": most_opens_in_a_run(loads),
        "loads_too_close": sum(b - a < MIN_GAP_S for a, b in itertools.pairwise(times)),
    }


def main() -> int:
    found = measures(parse_loads(psql(LOADS_SQL)), int(psql(TEXTS_SQL)))
    for name, value in found.items():
        print(f"{name} = {value}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
