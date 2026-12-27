"""`checks/dashboard_blocked_span.py`: the measure behind `dashboard-shows-blocked.toml`."""

from __future__ import annotations

import importlib.util
import tomllib
from pathlib import Path

import pytest

SPAN = Path(__file__).resolve().parent.parent / "checks" / "dashboard_blocked_span.py"


def load_span():
    spec = importlib.util.spec_from_file_location("dashboard_blocked_span", SPAN)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


span = load_span()

LOCKED = "challenged: account locked -- a person's step: run `login x` & clear it"
# The live page's table on 2026-12-27, two rows of it.
PAGE = (
    '<table id="tables"><tr><td>posts</td><td class="n">3</td></tr></table>'
    '<table id="platforms"><tr><th>platform</th><th class="n">posts</th><th>last seen</th>'
    "<th>status</th></tr>"
    '<tr><td>reddit</td><td class="n">136,532</td><td>9 min ago</td><td class="ok">ok</td></tr>'
    '<tr><td>x</td><td class="n">62,340</td><td>18 h ago</td><td class="bad">BLOCKED for 6 h: '
    "challenged: account locked -- a person's step: on DESKTOP-B9FC8VP, run `login x` &amp; "
    "clear it</td></tr></table>"
)


def test_blocked_platforms_read_psql_rows_with_their_reason():
    sep = span.SEPARATOR
    assert span.blocked_platforms(f"reddit{sep}HTTP 403\nx{sep}\n\n") == {
        "reddit": "HTTP 403",
        "x": "",
    }
    assert span.blocked_platforms("") == {}


def test_statuses_are_read_off_the_platforms_table_alone():
    shown = span.shown_statuses(PAGE)
    assert shown["reddit"] == "ok"
    assert shown["x"].startswith("BLOCKED for 6 h: challenged: account locked")
    assert set(shown) == {"reddit", "x"}


def test_a_page_with_no_platforms_table_is_no_reading():
    with pytest.raises(SystemExit):
        span.shown_statuses("<title>social-scraper (starting)</title>")


def test_a_blocked_row_that_says_so_and_why_passes():
    """The page names the PC in the middle of the stored reason."""
    assert span.readings({"x": LOCKED}, span.shown_statuses(PAGE)) == {
        "blocked": 1,
        "unflagged": 0,
        "unexplained": 0,
    }


@pytest.mark.parametrize(
    ("status", "unflagged", "unexplained"),
    [
        ("ok", 1, 1),  # the symptom: nothing on the page but an old "last seen"
        ("BLOCKED for 6 h", 0, 1),
        ("failing (3 in a row): HTTP 403", 1, 0),
        (None, 1, 1),  # a platform with no row at all
    ],
)
def test_what_a_row_leaves_out_is_counted(status, unflagged, unexplained):
    shown = {} if status is None else {"reddit": status}
    found = span.readings({"reddit": "HTTP 403"}, shown)
    assert (found["unflagged"], found["unexplained"]) == (unflagged, unexplained)


def test_a_block_with_no_stored_reason_cannot_be_explained():
    assert not span.explains("BLOCKED for 6 h", "")


def test_main_counts_only_blocks_that_held_while_the_page_was_drawn(monkeypatch, capsys):
    reads = iter([{"x": LOCKED, "reddit": "HTTP 403"}, {"x": LOCKED, "bluesky": "HTTP 500"}])
    monkeypatch.setattr(span, "read_blocked", lambda: next(reads))
    monkeypatch.setattr(span, "rendered_page", lambda: PAGE)
    assert span.main() == 0
    out = capsys.readouterr().out
    assert "blocked = 1\nunflagged = 0\nunexplained = 0\n" in out


def test_the_check_bounds_every_number_the_script_prints():
    toml = tomllib.loads(SPAN.with_name("dashboard-shows-blocked.toml").read_text("utf-8"))
    assert toml["case"] == "blocked"
    assert toml["measure"] == {
        "blocked": {"min": 1},
        "unflagged": {"max": 0},
        "unexplained": {"max": 0},
    }
    assert set(span.readings({}, {})) == set(toml["measure"])
