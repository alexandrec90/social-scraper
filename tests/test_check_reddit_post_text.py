"""`checks/reddit_post_text.py`: the measure behind `reddit-keeps-post-text.toml`."""

from __future__ import annotations

import importlib.util
import tomllib
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "checks" / "reddit_post_text.py"


@pytest.fixture
def check():
    spec = importlib.util.spec_from_file_location("reddit_post_text", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_parse_loads_reads_psql_unaligned_output(check):
    assert check.parse_loads("10.5,warm_up,200\n40,post,404\n\n") == [
        (10.5, "warm_up", 200),
        (40.0, "post", 404),
    ]


def test_opens_are_counted_per_run(check):
    kinds = ["post", "warm_up", "post", "listing:new", "post", "warm_up:js_challenge", "post"]
    assert check.most_opens_in_a_run([(i * 20.0, k, 200) for i, k in enumerate(kinds)]) == 2


def runs(count: int) -> list[tuple[float, str, int]]:
    """`count` finished runs, each opening six posts of one listing and then reading on."""
    kinds = ["warm_up", "listing:new", *["post"] * 6, "listing:comments"] * count
    return [(i * 20.0, kind, 200) for i, kind in enumerate(kinds)]


def test_measures_count_lost_texts_and_close_loads(check):
    loads = runs(5)
    end = loads[-1][0]
    # The 404 is a deleted post, with no text to keep.
    loads += [(end + 10, "warm_up", 200), (end + 40, "post", 404), (end + 70, "listing:new", 200)]
    assert check.measures(loads, texts=15) == {
        "posts_opened": 30,
        "opened_without_text_pct": 50.0,
        "most_opens_in_a_run": 6,
        "loads_too_close": 1,
    }


def test_the_share_without_text_waits_for_enough_opens(check):
    bounds = tomllib.loads(SCRIPT.with_name("reddit-keeps-post-text.toml").read_text("utf-8"))
    assert bounds["case"] == "posts_opened"
    assert bounds["measure"]["posts_opened"]["min"] == check.ENOUGH_OPENS
    few = check.measures(runs(4), texts=0)
    assert (few["posts_opened"], few["opened_without_text_pct"]) == (24, 0)
    assert check.measures(runs(5), texts=0)["opened_without_text_pct"] == 100


def test_opens_of_a_listing_still_being_read_are_not_lost_texts(check):
    """Their texts are stored together, after the last of them is open."""
    loads = runs(5)
    end = loads[-1][0]
    reading = [*loads, (end + 20, "listing:new", 200)]
    reading += [(end + 40 + i * 20, "post", 200) for i in range(6)]
    found = check.measures(reading, texts=30)
    assert (found["posts_opened"], found["opened_without_text_pct"]) == (30, 0)
    # The next load comes after the page was stored, so a missing text is a lost one.
    found = check.measures([*reading, (end + 200, "listing:comments", 200)], texts=30)
    assert (found["posts_opened"], found["opened_without_text_pct"]) == (36, 16.7)


def test_no_loads_measure_as_nothing_opened(check):
    assert set(check.measures([], texts=0).values()) == {0}


def test_main_prints_each_measure(check, monkeypatch, capsys):
    loads = "0,warm_up,200\n20,post,200\n40,listing:comments,200\n"
    answers = {check.LOADS_SQL: loads, check.TEXTS_SQL: "1\n"}
    monkeypatch.setattr(check, "psql", answers.__getitem__)
    assert check.main() == 0
    assert "posts_opened = 1\nopened_without_text_pct = 0\n" in capsys.readouterr().out


def test_psql_reads_through_the_db_container(check, monkeypatch):
    seen = {}

    def run(cmd, **kw):
        seen["cmd"] = cmd
        return type("Done", (), {"stdout": "1\n"})()

    monkeypatch.setattr(check.subprocess, "run", run)
    assert check.psql("select 1") == "1\n"
    assert seen["cmd"][:3] == ["docker", "exec", "-i"] and seen["cmd"][-1] == "select 1"
