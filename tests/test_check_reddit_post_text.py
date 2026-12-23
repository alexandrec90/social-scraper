"""`checks/reddit_post_text.py`: the measure behind `reddit-keeps-post-text.toml`."""

from __future__ import annotations

import importlib.util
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


def test_measures_count_lost_texts_and_close_loads(check):
    loads = [(0.0, "warm_up", 200), (20.0, "post", 200), (30.0, "post", 200), (60.0, "post", 404)]
    assert check.measures(loads, texts=1) == {
        "posts_opened": 2,  # the 404 is a deleted post, with no text to keep
        "opened_without_text_pct": 50.0,
        "most_opens_in_a_run": 3,
        "loads_too_close": 1,
    }


def test_no_loads_measure_as_nothing_opened(check):
    assert set(check.measures([], texts=0).values()) == {0}


def test_main_prints_each_measure(check, monkeypatch, capsys):
    answers = {check.LOADS_SQL: "0,warm_up,200\n20,post,200\n", check.TEXTS_SQL: "1\n"}
    monkeypatch.setattr(check, "psql", answers.__getitem__)
    assert check.main() == 0
    assert "posts_opened = 1\nopened_without_text_pct = 0.0\n" in capsys.readouterr().out


def test_psql_reads_through_the_db_container(check, monkeypatch):
    seen = {}

    def run(cmd, **kw):
        seen["cmd"] = cmd
        return type("Done", (), {"stdout": "1\n"})()

    monkeypatch.setattr(check.subprocess, "run", run)
    assert check.psql("select 1") == "1\n"
    assert seen["cmd"][:3] == ["docker", "exec", "-i"] and seen["cmd"][-1] == "select 1"
