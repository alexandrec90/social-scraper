"""`checks/x_blur_navigation.py`: counting the collector's X crawls and the blur crash."""

import datetime as dt
import importlib.util
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "checks" / "x_blur_navigation.py"

CRAWLED = (
    "# collector social-scraper 2026-12-19T11:30:02 -- exit 0\n"
    "2026-12-19 11:34:16,397 INFO social_scraper.x.scraper: x cycle: 1 searches, 2 timelines\n"
    "2026-12-19 11:35:40,194 INFO social_scraper.runner: crawls done; pruning and exporting\n"
)
CHALLENGED = (
    "# collector social-scraper 2026-12-19T11:00:02 -- exit 1\n"
    "2026-12-19 11:04:16,397 INFO social_scraper.x.scraper: x cycle: 1 searches, 2 timelines\n"
    "FAILED -- x: challenged: account locked or challenged (https://x.com/account/access)\n"
)
DESTROYED = (
    "# collector social-scraper 2026-12-19T10:30:02 -- exit 1\n"
    "2026-12-19 10:34:16,397 INFO social_scraper.x.scraper: x cycle: 1 searches, 2 timelines\n"
    "playwright._impl._errors.Error: Page.evaluate: Execution context was destroyed, "
    "most likely because of a navigation\n"
    "FAILED -- x: Error: Page.evaluate: Execution context was destroyed\n"
)
X_PAUSED = "# collector social-scraper 2026-12-19T12:00:02 -- exit 0\n"


@pytest.fixture(scope="module")
def check():
    spec = importlib.util.spec_from_file_location("x_blur_navigation_check", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def values(check, *texts: str) -> dict[str, int]:
    return {k: int(v) for k, v in (line.split(" = ") for line in check.report(texts))}


def test_a_crawl_past_no_challenge_counts_and_a_challenged_one_does_not(check):
    found = values(check, CRAWLED, CHALLENGED, X_PAUSED)
    assert found == {"x_crawled_runs": 1, "context_destroyed_runs": 0}


def test_the_blur_crash_is_counted(check):
    found = values(check, DESTROYED, CRAWLED)
    assert found["context_destroyed_runs"] == 1


def test_no_runs_is_all_zeros(check):
    assert values(check) == {"x_crawled_runs": 0, "context_destroyed_runs": 0}


def test_run_started_reads_the_log_name_and_ignores_other_files(check):
    assert check.run_started("social-scraper-20261219-103002.log") == dt.datetime(
        2026, 12, 19, 10, 30, 2
    )
    assert check.run_started("sports_betting-20261219-103002.log") is None
    assert check.run_started("social-scraper-latest.log") is None


def test_only_runs_since_the_deploy_are_read(check, tmp_path):
    (tmp_path / "social-scraper-20261219-103002.log").write_text(DESTROYED, encoding="utf-8")
    (tmp_path / "social-scraper-20261219-113002.log").write_text(CRAWLED, encoding="utf-8")
    (tmp_path / "notes.log").write_text(DESTROYED, encoding="utf-8")
    texts = check.run_texts(tmp_path, dt.datetime(2026, 12, 19, 11, 0))
    assert texts == [CRAWLED]


def test_main_prints_the_values(check, tmp_path, capsys):
    (tmp_path / "social-scraper-20261219-113002.log").write_text(CRAWLED, encoding="utf-8")
    assert check.main([str(tmp_path), "--since", "2026-12-19T11:00"]) == 0
    assert capsys.readouterr().out.splitlines() == [
        "x_crawled_runs = 1",
        "context_destroyed_runs = 0",
    ]


def test_main_fails_naming_a_missing_directory(check, tmp_path, capsys):
    assert check.main([str(tmp_path / "absent")]) == 1
    assert "no collector run logs" in capsys.readouterr().err
