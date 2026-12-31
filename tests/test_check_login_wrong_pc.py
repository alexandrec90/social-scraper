"""`checks/login_wrong_pc.py`: the measure behind `login-refuses-wrong-pc.toml`."""

from __future__ import annotations

import importlib.util
import subprocess
from pathlib import Path

import pytest

SPAN = Path(__file__).resolve().parent.parent / "checks" / "login_wrong_pc.py"


@pytest.fixture
def span():
    spec = importlib.util.spec_from_file_location("login_wrong_pc", SPAN)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class FakeProc:
    pid, returncode = 1, 1

    def __init__(self, output):
        self.output = output

    def communicate(self, timeout):
        if self.output is None:
            raise subprocess.TimeoutExpired("login", timeout)
        return self.output, None


def test_a_refusal_ends_non_zero_and_names_the_pc(span):
    assert span.refused(1, "this PC (PC-A) does not run", "pc-a")
    assert not span.refused(0, "PC-A", "pc-a")
    assert not span.refused(1, "database down", "pc-a")
    assert not span.refused(1, "Traceback ... PC-A", "pc-a")


def test_runs_here_reads_devkits_record(span, tmp_path):
    assert not span.runs_here(tmp_path)
    record = tmp_path / span.ASSIGNMENT
    record.parent.mkdir()
    record.write_text('{"social-scraper": "run"}', encoding="utf-8")
    assert span.runs_here(tmp_path)


def test_the_switch_is_off_where_the_scraper_runs(span, monkeypatch, capsys):
    monkeypatch.setattr(span, "runs_here", lambda devkit: True)
    assert span.main(["--switch"]) == 0
    assert capsys.readouterr().out == "on = 0\n"


@pytest.mark.parametrize(
    ("output", "printed"),
    [("this PC (PC-A)", "refused = 1\nopened = 0\n"), (None, "refused = 0\nopened = 1\n")],
)
def test_main_tells_a_refusal_from_an_open_window(span, monkeypatch, capsys, output, printed):
    ended = []
    monkeypatch.setattr(span.platform, "node", lambda: "PC-A")
    monkeypatch.setattr(span.subprocess, "Popen", lambda *a, **kw: FakeProc(output))
    monkeypatch.setattr(span, "end_tree", ended.append)
    assert span.main([]) == 0
    assert capsys.readouterr().out == printed
    assert len(ended) == (output is None), "a window left open would hold the profile"


def test_end_tree_ends_the_browser_under_the_command_too(span, monkeypatch):
    calls = []

    class Waited(FakeProc):
        def wait(self, timeout):
            calls.append("waited")

    monkeypatch.setattr(span.subprocess, "run", lambda argv, **kw: calls.append(argv))
    span.end_tree(Waited(""))
    assert calls == [["taskkill", "/PID", "1", "/T", "/F"], "waited"]
