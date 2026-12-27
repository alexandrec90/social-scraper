"""Measure `checks/dashboard-shows-blocked.toml`: does the page say who is blocked, and why?

Stdlib only: the checker runs it with the machine's Python. The truth is the collector's
`throttle_state`, read through the `db` container; the claim is the Platforms table the
owner reads, as headless Chrome renders the live dashboard behind devkit's gateway. The
page is drawn by its own script, so neither its source nor `/api/snapshot` says what is on
it: a check that read the snapshot passed whatever the table showed (2026-12-22).

Prints `blocked = N`, the platforms the breaker has blocked, and two counts of those: the
ones whose row does not say BLOCKED (`unflagged`), and the ones whose row does not give the
breaker's reason (`unexplained`).
"""

from __future__ import annotations

import html
import re
import shutil
import subprocess
import sys
import tempfile
import urllib.request
from pathlib import Path

PAGE_URL = "http://127.0.0.1:8002/"
SNAPSHOT_URL = PAGE_URL + "api/snapshot"
SEPARATOR = "\x1f"
BLOCKED_SQL = (
    "select platform, coalesce(reason, '') from throttle_state where blocked_until > now()"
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
    SEPARATOR,
    "-c",
    BLOCKED_SQL,
]
BROWSERS = (
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
    r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
    r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
)
# How much of the page's own time Chrome lets pass before it prints the page: the table is
# drawn as soon as the first snapshot answers.
PAGE_MS = 20_000
TABLE = re.compile(r'<table id="platforms">(.*?)</table>', re.S)


def blocked_platforms(psql_output: str) -> dict[str, str]:
    """`{platform: the breaker's reason}` off psql's unaligned rows."""
    found = {}
    for line in psql_output.splitlines():
        platform, _, reason = line.partition(SEPARATOR)
        if platform.strip():
            found[platform.strip()] = reason.strip()
    return found


def shown_statuses(page: str) -> dict[str, str]:
    """`{platform: the text of its status cell}` off the rendered Platforms table."""
    table = TABLE.search(page)
    if table is None:
        raise SystemExit("the rendered page has no Platforms table")
    found = {}
    for row in re.findall(r"<tr>(.*?)</tr>", table[1], re.S):
        cells = [
            " ".join(html.unescape(re.sub(r"<[^>]+>", "", cell)).split())
            for cell in re.findall(r"<td[^>]*>(.*?)</td>", row, re.S)
        ]
        if len(cells) > 1:
            found[cells[0]] = cells[-1]
    return found


def explains(status: str, reason: str) -> bool:
    """Whether a status cell gives `reason`. Word by word, since the page names the PC in
    the middle of a person's step (`throttle.name_pc`)."""
    return bool(reason) and set(reason.split()) <= set(re.split(r"[\s,]+", status))


def readings(blocked: dict[str, str], shown: dict[str, str]) -> dict[str, int]:
    """The numbers the check bounds."""
    return {
        "blocked": len(blocked),
        "unflagged": sum(not shown.get(p, "").startswith("BLOCKED") for p in blocked),
        "unexplained": sum(not explains(shown.get(p, ""), why) for p, why in blocked.items()),
    }


def read_blocked() -> dict[str, str]:
    done = subprocess.run(
        PSQL, capture_output=True, text=True, encoding="utf-8", check=True, timeout=60
    )
    return blocked_platforms(done.stdout)


def rendered_page() -> str:
    """The dashboard's page as a browser draws it."""
    browser = next((b for b in BROWSERS if Path(b).is_file()), shutil.which("chrome"))
    if not browser:
        raise SystemExit("no Chrome or Edge on this PC to draw the page with")
    # Wakes the dashboard first: the gateway holds a request that is not a page load until
    # it serves, where a page load gets the gateway's own "starting" page.
    with urllib.request.urlopen(SNAPSHOT_URL, timeout=120) as response:
        response.read()
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as profile:
        done = subprocess.run(
            [
                browser,
                "--headless=new",
                "--disable-gpu",
                "--no-first-run",
                f"--user-data-dir={profile}",
                f"--virtual-time-budget={PAGE_MS}",
                "--dump-dom",
                PAGE_URL,
            ],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=True,
            timeout=120,
        )
    return done.stdout


def main() -> int:
    before = read_blocked()
    shown = shown_statuses(rendered_page())
    # A block that began or ran out while the page was drawn says nothing about the page.
    after = read_blocked()
    blocked = {p: why for p, why in after.items() if before.get(p) == why}
    for platform in sorted(blocked):
        print(f"{platform}: the page says {shown.get(platform, 'nothing')!r}")
    for name, value in readings(blocked, shown).items():
        print(f"{name} = {value}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
