"""Measure, over the scheduled collector's real runs, whether X's crawl still dies of a
navigation during a minimized capture's blur (`checks/x-crawl-survives-navigation.toml`).

devkit's collector writes one log per run, `social-scraper-YYYYMMDD-HHMMSS.log` (local
time), under its `logs/collector-runs/`. A run whose log names
`Execution context was destroyed` is the crash #216 fixed: before it, that error ended
the whole X crawl and failed the scrape (2026-12-19 10:35). A run in which X crawled a
page the scraper did not judge a challenge is one where the race could have happened.

Prints `name = value` lines, as an acceptance check's `run` must.
"""

from __future__ import annotations

import argparse
import datetime as dt
import re
import sys
from collections.abc import Iterable
from pathlib import Path

RUN_NAME = re.compile(r"^social-scraper-(\d{8}-\d{6})\.log$")
CONTEXT_DESTROYED = "Execution context was destroyed"
X_CYCLE = "social_scraper.x.scraper: x cycle:"
X_CHALLENGED = "FAILED -- x: challenged"
# The first collector run on 53a48cb (#216), on the collector PC's local clock.
DEFAULT_SINCE = dt.datetime(2026, 12, 19, 11, 0)


def run_started(name: str) -> dt.datetime | None:
    """When a collector run began, from its log's name; None for any other file."""
    match = RUN_NAME.match(name)
    if match is None:
        return None
    return dt.datetime.strptime(match.group(1), "%Y%m%d-%H%M%S")


def classify(text: str) -> tuple[bool, bool]:
    """(X crawled past any challenge, the run died of a destroyed context)."""
    crawled = X_CYCLE in text and X_CHALLENGED not in text
    return crawled, CONTEXT_DESTROYED in text


def report(runs: Iterable[str]) -> list[str]:
    """The check's values for these runs' log texts."""
    crawled = destroyed = 0
    for text in runs:
        ran, died = classify(text)
        crawled += ran
        destroyed += died
    return [f"x_crawled_runs = {crawled}", f"context_destroyed_runs = {destroyed}"]


def run_texts(directory: Path, since: dt.datetime) -> list[str]:
    """The text of every collector run log in `directory` that began at or after `since`."""
    texts = []
    for path in sorted(directory.glob("social-scraper-*.log")):
        started = run_started(path.name)
        if started is not None and started >= since:
            texts.append(path.read_text(encoding="utf-8", errors="replace"))
    return texts


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("runs_dir", type=Path, help="devkit's logs/collector-runs")
    parser.add_argument(
        "--since",
        type=dt.datetime.fromisoformat,
        default=DEFAULT_SINCE,
        help="count runs that began at or after this local time",
    )
    args = parser.parse_args(argv)
    if not args.runs_dir.is_dir():
        print(f"no collector run logs at {args.runs_dir}", file=sys.stderr)
        return 1
    for line in report(run_texts(args.runs_dir, args.since)):
        print(line)
    return 0


if __name__ == "__main__":
    sys.exit(main())
