"""`checks/person_step_pc.py`: the measure behind `person-step-names-the-pc.toml` and
`last-run-card-names-the-pc.toml`."""

from __future__ import annotations

import importlib.util
from pathlib import Path

SPAN = Path(__file__).resolve().parent.parent / "checks" / "person_step_pc.py"


def load_span():
    spec = importlib.util.spec_from_file_location("person_step_pc", SPAN)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_steps_are_read_from_the_reasons_that_ask_for_one():
    span = load_span()
    snapshot = {
        "platforms": [
            {"platform": "x", "reason": "locked -- a person's step: on PC-B, log in"},
            {"platform": "reddit", "reason": "challenged: HTTP 403"},
            {"platform": "bluesky", "reason": None},
        ]
    }
    assert span.steps(snapshot) == [" on PC-B, log in"]
    assert span.steps({}) == []


def test_last_run_steps_are_read_from_the_errors_the_card_shows():
    span = load_span()
    errors = ["x: locked -- a person's step: log in", "reddit: boom"]
    assert span.last_run_steps({"lastRun": {"errors": errors}}) == [" log in"]
    assert span.last_run_steps({"lastRun": {"errors": []}}) == []
    assert span.last_run_steps({"lastRun": None}) == []


def test_a_step_that_does_not_name_the_pc_is_counted():
    span = load_span()
    assert span.unnamed([" on PC-B, log in", " log in"], "pc-b") == [" log in"]
