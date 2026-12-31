#!/usr/bin/env python3
"""Put a platform's login window on the screen of the PC that runs the scraper.

    python scripts/open-login.py x --on desktop-b9fc8vp   # from any PC, over SSH
    python scripts/open-login.py x                        # on that PC itself

For an agent, or for a person at another PC. It waits until no scrape has the browser
profile open, opens `social-scraper login <platform>` where the person can see it, and
waits until they close the window. **Signing in, and any captcha or code, is theirs**:
nothing here types into the window.

A window started over SSH is on no screen, because SSH runs in Windows session 0. A
scheduled task registered for the signed-in user runs in that user's own session instead
(tried on DESKTOP-B9FC8VP, 2026-12-30), so this registers one, starts it and removes it.

`--rehearse` does all of that but the wait for the profile and the window, and prints
`on_screen = 1` when what it started ran in the person's session.

Exit 0 when the login command succeeded, 1 when it refused or failed, 3 when the window was
still open after `--wait-minutes`. What happened is in `logs/open-login.json`, on the PC
with the window. Stdlib only: it runs with the machine's Python, before any `.venv`.
"""

from __future__ import annotations

import argparse
import base64
import ctypes
import json
import shutil
import subprocess
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))
from social_scraper import signin  # noqa: E402 - the path above is what makes it importable

TASK = "social-scraper-open-login"
RESULT = REPO_ROOT / "logs" / "open-login.json"
# Where every PC keeps this checkout, from the home folder an SSH command starts in.
REMOTE_SCRIPT = "vs-code/social-scraper/scripts/open-login.py"
# A scrape ends inside its 30-minute cycle, so a profile held longer is not a scrape's.
PROFILE_WAIT_S = 35 * 60
START_WAIT_S = 30
POLL_S = 2.0
STILL_OPEN = 3


def remote_command(host: str, platform: str, wait_minutes: int, rehearse: bool) -> list[str]:
    """The same call on `host`: one plain command, since a PC's SSH shell is `cmd.exe` or
    PowerShell and they agree on nothing longer."""
    argv = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", host, "python"]
    argv += [REMOTE_SCRIPT, platform, "--wait-minutes", str(wait_minutes)]
    return [*argv, "--rehearse"] if rehearse else argv


def quoted(text: str) -> str:
    """`text` as a PowerShell literal."""
    return "'" + text.replace("'", "''") + "'"


def start_script(python: str, platform: str, rehearse: bool) -> str:
    """PowerShell that runs this script's `--window` half in the signed-in user's session."""
    arguments = f'"{Path(__file__).resolve()}" {platform} --window'
    if rehearse:
        arguments += " --rehearse"
    return "\n".join(
        [
            "$ErrorActionPreference = 'Stop'",
            "$ProgressPreference = 'SilentlyContinue'",
            "$me = [Security.Principal.WindowsIdentity]::GetCurrent().Name",
            f"$do = New-ScheduledTaskAction -Execute {quoted(python)} "
            f"-Argument {quoted(arguments)} -WorkingDirectory {quoted(str(REPO_ROOT))}",
            "$as = New-ScheduledTaskPrincipal -UserId $me -LogonType Interactive -RunLevel Limited",
            "$how = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries",
            f"Register-ScheduledTask -TaskName {quoted(TASK)} -Action $do -Principal $as "
            "-Settings $how -Force | Out-Null",
            f"Start-ScheduledTask -TaskName {quoted(TASK)}",
        ]
    )


def remove_script() -> str:
    """Forget the task. A window it opened stays: only the registration goes."""
    return (
        f"Unregister-ScheduledTask -TaskName {quoted(TASK)} -Confirm:$false "
        "-ErrorAction SilentlyContinue; exit 0"
    )


def powershell(script: str) -> subprocess.CompletedProcess[str]:
    encoded = base64.b64encode(script.encode("utf-16-le")).decode("ascii")
    argv = ["powershell", "-NoProfile", "-NonInteractive", "-EncodedCommand", encoded]
    return subprocess.run(argv, capture_output=True, text=True, check=False, timeout=60)


def windowless(python: str) -> str:
    """`pythonw.exe` beside `python`, so the task shows no console of its own."""
    beside = Path(python).with_name("pythonw.exe")
    return str(beside) if beside.is_file() else python


def session_id() -> int:
    """The Windows session this process is in: 0 has no screen."""
    kernel32 = ctypes.windll.kernel32
    found = ctypes.c_ulong(0)
    if not kernel32.ProcessIdToSessionId(kernel32.GetCurrentProcessId(), ctypes.byref(found)):
        return 0
    return found.value


def write_result(body: dict) -> None:
    """Whole or not at all: the other half of this script reads it as it is written."""
    RESULT.parent.mkdir(parents=True, exist_ok=True)
    partial = RESULT.with_suffix(".tmp")
    partial.write_text(json.dumps(body, indent=2), encoding="utf-8")
    partial.replace(RESULT)


def read_result() -> dict:
    try:
        body = json.loads(RESULT.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return body if isinstance(body, dict) else {}


def wait_for(ready, seconds: float) -> bool:
    """Whether `ready()` came true within `seconds`."""
    deadline = time.monotonic() + seconds
    while not ready():
        if time.monotonic() >= deadline:
            return False
        time.sleep(POLL_S)
    return True


def window(platform: str, rehearse: bool) -> int:
    """The half the task runs, on the person's screen: the login command, and its outcome."""
    body = {"platform": platform, "session": session_id(), "code": None, "output": ""}
    write_result(body)
    if rehearse:
        code, output = 0, "rehearsal: no window was opened"
    elif (uv := shutil.which("uv")) is None:
        code, output = 2, "uv is not on PATH"
    else:
        done = subprocess.run(
            [uv, "run", "social-scraper", "login", platform],
            cwd=REPO_ROOT,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            check=False,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        code, output = done.returncode, done.stdout
    write_result(body | {"code": code, "output": output})
    return code


def refuse(body: str) -> int:
    write_result({"code": 1, "output": body})
    print(body)
    return 1


def open_here(platform: str, wait_minutes: int, rehearse: bool) -> int:
    """Open the window on this PC's screen, and wait until the person closes it."""
    # `Settings.data_dir`'s default; `login` itself refuses a profile in use elsewhere.
    profile = REPO_ROOT / "data" / "browser-profiles" / platform
    why_not = signin.refusal(platform, profile)
    if why_not and not signin.runs_here(signin.devkit_dir()):
        return refuse(why_not)
    if not rehearse and signin.in_use(profile):
        print(f"waiting for the scrape that has the {platform} profile open", flush=True)
        if not wait_for(lambda: not signin.in_use(profile), PROFILE_WAIT_S):
            return refuse(f"the {platform} profile is still open after {PROFILE_WAIT_S // 60} min")
    RESULT.unlink(missing_ok=True)
    try:
        started = powershell(start_script(windowless(sys.executable), platform, rehearse))
        if started.returncode:
            return refuse(f"the window could not be started: {started.stderr.strip()}")
        if not wait_for(read_result, START_WAIT_S):
            return refuse("nothing started: nobody is signed in to Windows on this PC")
        if not rehearse:
            print("the login window is open on this PC's screen", flush=True)
        ended = wait_for(lambda: read_result().get("code") is not None, wait_minutes * 60)
    finally:
        powershell(remove_script())
    result = read_result()
    if rehearse:
        print(f"on_screen = {int(ended and result.get('session', 0) > 0)}")
        return 0 if ended else 1
    if not ended:
        print(f"the window is still open after {wait_minutes} min; its outcome goes to {RESULT}")
        return STILL_OPEN
    print(result.get("output", "").strip())
    return 0 if result["code"] == 0 else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("platform", choices=("reddit", "x"))
    parser.add_argument("--on", metavar="HOST", help="the PC that runs the scraper, over SSH")
    parser.add_argument("--wait-minutes", type=int, default=60)
    parser.add_argument("--rehearse", action="store_true", help="everything but the window")
    parser.add_argument("--window", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    if args.on:
        command = remote_command(args.on, args.platform, args.wait_minutes, args.rehearse)
        return subprocess.run(command, check=False).returncode
    if args.window:
        return window(args.platform, args.rehearse)
    return open_here(args.platform, args.wait_minutes, args.rehearse)


if __name__ == "__main__":
    sys.exit(main())
