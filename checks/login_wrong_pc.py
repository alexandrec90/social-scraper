"""Measure `checks/login-refuses-wrong-pc.toml`: does `login x` refuse on this PC?

Stdlib only: the checker runs it with the machine's Python, on a PC that does not run the
scraper. It runs the command the owner ran. `--switch` prints `on = 0` where devkit has
this PC run the scraper, since the login belongs there.
"""

from __future__ import annotations

import json
import platform
import subprocess
import sys
from pathlib import Path

CHECKOUT = Path(__file__).resolve().parent.parent
ASSIGNMENT = Path("logs/collectors.machine.json")
LOGIN = ["uv", "run", "social-scraper", "login", "x"]
# Long enough for `uv run` to start; a login that did open waits for a person forever.
LIMIT_S = 45


def runs_here(devkit: Path) -> bool:
    try:
        modes = json.loads((devkit / ASSIGNMENT).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    return isinstance(modes, dict) and modes.get("social-scraper") == "run"


def refused(code: int, output: str, host: str) -> bool:
    return code != 0 and host.lower() in output.lower() and "Traceback" not in output


def end_tree(proc: subprocess.Popen) -> None:
    """End the command and the Chrome under it, which would hold the profile."""
    subprocess.run(
        ["taskkill", "/PID", str(proc.pid), "/T", "/F"], capture_output=True, check=False
    )
    proc.wait(timeout=10)


def main(argv: list[str]) -> int:
    if "--switch" in argv:
        print(f"on = {0 if runs_here(CHECKOUT.parent / 'devkit') else 1}")
        return 0
    proc = subprocess.Popen(
        LOGIN, cwd=CHECKOUT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
    )
    try:
        output, _ = proc.communicate(timeout=LIMIT_S)
    except subprocess.TimeoutExpired:
        end_tree(proc)
        print("refused = 0")
        print("opened = 1")
        return 0
    print(f"refused = {int(refused(proc.returncode, output, platform.node()))}")
    print("opened = 0")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
