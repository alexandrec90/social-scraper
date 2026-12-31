"""`social_scraper.signin`: when `login` refuses, and the command around it."""

import json
from pathlib import Path

import pytest

from social_scraper import signin
from social_scraper.cli import main


@pytest.fixture
def devkit(tmp_path, monkeypatch):
    root = tmp_path / "devkit"
    (root / "logs").mkdir(parents=True)
    monkeypatch.setenv("DEVKIT_DIR", str(root))
    monkeypatch.setattr("socket.gethostname", lambda: "PC-A")
    return root


def assign(devkit, body):
    (devkit / signin.ASSIGNMENT).write_text(body, encoding="utf-8")


def hold(monkeypatch):
    """Chrome has the profile open: Windows then refuses to open its lockfile."""

    def refuse(self, *a, **kw):
        raise PermissionError(13, "in use", str(self))

    monkeypatch.setattr(Path, "open", refuse)


def test_devkit_dir_is_the_variable_else_the_checkout_beside(monkeypatch, tmp_path):
    monkeypatch.setenv("DEVKIT_DIR", str(tmp_path))
    assert signin.devkit_dir() == tmp_path
    monkeypatch.delenv("DEVKIT_DIR")
    assert signin.devkit_dir() == signin.CHECKOUT.parent / "devkit"


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        (json.dumps({"social-scraper": "run"}), True),
        (json.dumps({"social-scraper": "stop"}), False),
        (json.dumps({"ibkr_trader": "run"}), False),
        ("not json", False),
        ("[]", False),
    ],
)
def test_runs_here_is_devkits_assignment(devkit, body, expected):
    assign(devkit, body)
    assert signin.runs_here(devkit) is expected


def test_a_pc_never_assigned_does_not_run_it_and_one_without_devkit_may(devkit, tmp_path):
    assert signin.runs_here(devkit) is False
    assert signin.runs_here(tmp_path / "no-devkit") is True


def test_a_profile_is_in_use_only_while_its_lockfile_is_held(tmp_path, monkeypatch):
    assert signin.in_use(tmp_path) is False
    (tmp_path / "lockfile").touch()  # what a power cut leaves behind
    assert signin.in_use(tmp_path) is False
    hold(monkeypatch)
    assert signin.in_use(tmp_path) is True


def test_the_wrong_pc_is_refused_by_name_unless_told_here(devkit, tmp_path):
    said = signin.refusal("x", tmp_path)
    assert "PC-A" in said and "does not run the scraper" in said
    assert signin.refusal("x", tmp_path, here=True) == ""


def test_a_running_scrape_is_named_as_the_reason(devkit, tmp_path, monkeypatch):
    assign(devkit, json.dumps({"social-scraper": "run"}))
    assert signin.refusal("x", tmp_path) == ""
    monkeypatch.setattr(signin, "in_use", lambda profile: True)
    assert "a scrape is running" in signin.refusal("x", tmp_path)
    assert "a scrape is running" in signin.refusal("x", tmp_path, here=True)


def test_login_on_the_wrong_pc_opens_no_window(devkit, tmp_path, monkeypatch, capsys):
    """2026-12-25: it took the owner's sign-in on a PC whose profile no scrape reads."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        "social_scraper.browser.open_for_login", lambda *a: pytest.fail("opened a window")
    )
    assert main(["login", "x"]) == 1
    assert "this PC (PC-A) does not run the scraper" in capsys.readouterr().out
