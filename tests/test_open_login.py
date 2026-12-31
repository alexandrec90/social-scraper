"""`scripts/open-login.py`: the login window, put on the scraper PC's screen."""

import base64
import ctypes
import importlib.util
import json
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "open-login.py"


@pytest.fixture
def tool(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("open_login", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "RESULT", tmp_path / "logs" / "open-login.json")
    monkeypatch.setattr(module, "POLL_S", 0)
    monkeypatch.setattr(module, "START_WAIT_S", 0)
    monkeypatch.setattr(module.signin, "runs_here", lambda devkit: True)
    monkeypatch.setattr(module.signin, "in_use", lambda profile: False)
    return module


def task_that(tool, monkeypatch, result, code=0):
    """Stand in for Windows: starting the task leaves `result` behind."""
    ran = []

    def fake(script):
        ran.append(script)
        if "Start-ScheduledTask" in script and result is not None:
            tool.write_result(result)
        return subprocess.CompletedProcess([], code, "", "access denied" if code else "")

    monkeypatch.setattr(tool, "powershell", fake)
    return ran


def test_on_another_pc_it_is_one_plain_command_over_ssh(tool, monkeypatch):
    calls = []

    def fake_run(argv, check):
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 3)

    monkeypatch.setattr(tool.subprocess, "run", fake_run)
    assert tool.main(["x", "--on", "pc-b", "--rehearse"]) == 3
    (argv,) = calls
    assert argv[0] == "ssh" and "pc-b" in argv
    assert argv[-6:] == ["python", tool.REMOTE_SCRIPT, "x", "--wait-minutes", "60", "--rehearse"]
    assert "--rehearse" not in tool.remote_command("pc-b", "x", 5, False)


def test_the_task_runs_in_the_persons_session_without_elevation(tool):
    script = tool.start_script("C:/o'brien/pythonw.exe", "x", False)
    assert "-LogonType Interactive -RunLevel Limited" in script
    assert "'C:/o''brien/pythonw.exe'" in script
    assert "x --window'" in script
    assert "x --window --rehearse'" in tool.start_script("p", "x", True)


def test_quoted_doubles_a_quote_so_a_path_cannot_end_the_literal(tool):
    assert tool.quoted("o'brien; exit") == "'o''brien; exit'"


def test_remove_script_forgets_the_task_and_never_fails(tool):
    script = tool.remove_script()
    assert f"-TaskName '{tool.TASK}'" in script
    assert script.endswith("exit 0")


def test_wait_for_looks_again_until_it_is_ready_or_out_of_time(tool):
    answers = iter([False, False, True])
    assert tool.wait_for(lambda: next(answers), 60)
    assert not tool.wait_for(lambda: False, 0)


def test_refuse_prints_and_records_why(tool, capsys):
    assert tool.refuse("not here") == 1
    assert capsys.readouterr().out == "not here\n"
    assert tool.read_result() == {"code": 1, "output": "not here"}


def test_open_here_does_not_report_the_previous_run_s_outcome(tool, monkeypatch):
    tool.write_result({"session": 1, "code": 0, "output": "last week"})
    task_that(tool, monkeypatch, None)
    assert tool.open_here("x", 1, False) == 1
    assert "nobody is signed in" in tool.read_result()["output"]


def test_window_returns_the_login_s_own_exit_code(tool, monkeypatch):
    monkeypatch.setattr(tool, "session_id", lambda: 1)
    monkeypatch.setattr(tool.shutil, "which", lambda name: "uv")
    monkeypatch.setattr(
        tool.subprocess, "run", lambda argv, **kw: subprocess.CompletedProcess(argv, 0, "ok")
    )
    assert tool.window("x", False) == 0
    assert tool.read_result()["output"] == "ok"


def test_powershell_is_handed_the_script_encoded(tool, monkeypatch):
    seen = []
    monkeypatch.setattr(tool.subprocess, "run", lambda argv, **kw: seen.append(argv))
    tool.powershell("exit 0")
    assert base64.b64decode(seen[0][-1]).decode("utf-16-le") == "exit 0"


def test_windowless_is_pythonw_when_there_is_one(tool, tmp_path):
    python = tmp_path / "python.exe"
    assert tool.windowless(str(python)) == str(python)
    (tmp_path / "pythonw.exe").touch()
    assert tool.windowless(str(python)) == str(tmp_path / "pythonw.exe")


def test_session_id_reads_windows_and_is_0_when_it_cannot(tool, monkeypatch):
    def windows(answers):
        def to_session(pid, out):
            out._obj.value = 2
            return answers

        kernel32 = SimpleNamespace(GetCurrentProcessId=lambda: 7, ProcessIdToSessionId=to_session)
        monkeypatch.setattr(ctypes, "windll", SimpleNamespace(kernel32=kernel32), raising=False)

    windows(1)
    assert tool.session_id() == 2
    windows(0)
    assert tool.session_id() == 0


def test_read_result_is_empty_for_a_missing_or_broken_file(tool):
    assert tool.read_result() == {}
    tool.write_result({"code": 0})
    assert tool.read_result() == {"code": 0}
    tool.RESULT.write_text("[]", encoding="utf-8")
    assert tool.read_result() == {}
    tool.RESULT.write_text("{", encoding="utf-8")
    assert tool.read_result() == {}


def test_the_login_s_outcome_is_reported_and_the_task_removed(tool, monkeypatch, capsys):
    ran = task_that(tool, monkeypatch, {"session": 1, "code": 0, "output": "x's pause is lifted\n"})
    assert tool.main(["x"]) == 0
    assert "x's pause is lifted" in capsys.readouterr().out
    assert "Unregister-ScheduledTask" in ran[-1]


def test_a_login_that_failed_is_a_failure(tool, monkeypatch, capsys):
    task_that(tool, monkeypatch, {"session": 1, "code": 5, "output": "no Chrome"})
    assert tool.main(["x"]) == 1
    assert "no Chrome" in capsys.readouterr().out


def test_a_window_left_open_is_neither_success_nor_failure(tool, monkeypatch, capsys):
    ran = task_that(tool, monkeypatch, {"session": 1, "code": None})
    assert tool.main(["x", "--wait-minutes", "0"]) == tool.STILL_OPEN
    assert "still open" in capsys.readouterr().out
    assert "Unregister-ScheduledTask" in ran[-1]


@pytest.mark.parametrize(("session", "printed"), [(1, "on_screen = 1"), (0, "on_screen = 0")])
def test_a_rehearsal_says_whether_it_reached_a_screen(
    tool, monkeypatch, capsys, session, printed
):
    task_that(tool, monkeypatch, {"session": session, "code": 0})
    monkeypatch.setattr(tool.signin, "in_use", lambda profile: True)  # not waited for
    assert tool.main(["x", "--rehearse"]) == 0
    assert capsys.readouterr().out.strip() == printed


def test_nobody_signed_in_to_windows_is_said(tool, monkeypatch, capsys):
    ran = task_that(tool, monkeypatch, None)
    assert tool.main(["x"]) == 1
    assert "nobody is signed in to Windows" in capsys.readouterr().out
    assert "Unregister-ScheduledTask" in ran[-1]
    assert json.loads(tool.RESULT.read_text(encoding="utf-8"))["code"] == 1


def test_a_task_windows_refuses_is_said(tool, monkeypatch, capsys):
    task_that(tool, monkeypatch, None, code=1)
    assert tool.main(["x"]) == 1
    assert "could not be started: access denied" in capsys.readouterr().out


def test_the_wrong_pc_is_refused_and_starts_nothing(tool, monkeypatch, capsys):
    ran = task_that(tool, monkeypatch, None)
    monkeypatch.setattr(tool.signin, "runs_here", lambda devkit: False)
    assert tool.main(["x"]) == 1
    assert "does not run the scraper" in capsys.readouterr().out
    assert ran == []


def test_it_waits_for_a_scrape_to_let_go_of_the_profile(tool, monkeypatch, capsys):
    held = iter([True, True, True, False])
    task_that(tool, monkeypatch, {"session": 1, "code": 0, "output": "done"})
    monkeypatch.setattr(tool.signin, "in_use", lambda profile: next(held))
    assert tool.main(["x"]) == 0
    assert "waiting for the scrape" in capsys.readouterr().out


def test_a_profile_never_let_go_of_is_given_up_on(tool, monkeypatch, capsys):
    ran = task_that(tool, monkeypatch, None)
    monkeypatch.setattr(tool, "PROFILE_WAIT_S", 0)
    monkeypatch.setattr(tool.signin, "in_use", lambda profile: True)
    assert tool.main(["x"]) == 1
    assert "still open" in capsys.readouterr().out
    assert ran == []


def test_the_window_half_runs_the_login_and_records_it(tool, monkeypatch):
    monkeypatch.setattr(tool, "session_id", lambda: 1)
    monkeypatch.setattr(tool.shutil, "which", lambda name: "uv")
    seen = []

    def fake_run(argv, **kw):
        seen.append(argv)
        assert tool.read_result()["code"] is None, "started is recorded before the window opens"
        return subprocess.CompletedProcess(argv, 1, "refused")

    monkeypatch.setattr(tool.subprocess, "run", fake_run)
    assert tool.main(["x", "--window"]) == 1
    assert seen == [["uv", "run", "social-scraper", "login", "x"]]
    result = tool.read_result()
    assert (result["session"], result["code"], result["output"]) == (1, 1, "refused")


def test_the_window_half_opens_nothing_in_a_rehearsal_or_without_uv(tool, monkeypatch):
    monkeypatch.setattr(tool, "session_id", lambda: 1)
    monkeypatch.setattr(tool.subprocess, "run", lambda *a, **kw: pytest.fail("ran something"))
    assert tool.main(["x", "--window", "--rehearse"]) == 0
    monkeypatch.setattr(tool.shutil, "which", lambda name: None)
    assert tool.main(["x", "--window"]) == 2
    assert tool.read_result()["output"] == "uv is not on PATH"
