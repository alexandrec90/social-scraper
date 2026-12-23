"""`checks/reddit_collecting_span.py`: the measure behind `reddit-collects-again.toml`."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

SPAN = Path(__file__).resolve().parent.parent / "checks" / "reddit_collecting_span.py"


def load_span():
    spec = importlib.util.spec_from_file_location("reddit_collecting_span", SPAN)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_measures_read_psql_unaligned_output():
    assert load_span().measures("12,0\n") == {"reddit_new_24h": 12, "reddit_blocked": 0}


def test_blocked_is_one_or_zero():
    assert load_span().measures("0,1")["reddit_blocked"] == 1


def test_unexpected_output_raises():
    with pytest.raises(ValueError):
        load_span().measures("")
