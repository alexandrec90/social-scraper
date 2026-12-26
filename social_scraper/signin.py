"""Whether `login` can do any good here and now, asked before its window opens.

A sign-in is kept in this PC's browser profile, which only a scrape on this PC reads. On
2026-12-25 the owner signed in to X on a PC that does not run the scraper, then on the one
that does while a scrape held the profile. The first took the sign-in and lost it; the
second ended in a Playwright traceback.
"""

from __future__ import annotations

import json
import os
import socket
from pathlib import Path

CHECKOUT = Path(__file__).resolve().parent.parent
# devkit's record of which collectors this PC runs (`collectors_config.ASSIGNMENT` there).
ASSIGNMENT = Path("logs/collectors.machine.json")
PROJECT = "social-scraper"


def devkit_dir() -> Path:
    """devkit's checkout: `$DEVKIT_DIR`, else beside this one."""
    named = os.environ.get("DEVKIT_DIR", "").strip()
    return Path(named) if named else CHECKOUT.parent / "devkit"


def runs_here(devkit: Path) -> bool:
    """Whether devkit has this PC run the scraper. With no devkit there is nobody to say
    otherwise, so it counts as yes; devkit reads a missing record as "not here"."""
    if not devkit.is_dir():
        return True
    try:
        modes = json.loads((devkit / ASSIGNMENT).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    return isinstance(modes, dict) and modes.get(PROJECT) == "run"


def in_use(profile: Path) -> bool:
    """Whether a Chrome has `profile` open. On Windows Chrome holds `lockfile` in it, which
    then cannot be opened; one left by a power cut can, and holds nothing."""
    try:
        (profile / "lockfile").open("rb").close()
    except PermissionError:
        return True
    except OSError:
        return False
    return False


def refusal(platform: str, profile: Path, *, here: bool = False) -> str:
    """Why signing in to `platform` now would be no use, and what to do; "" when it is
    worth doing. `here` is the person saying this is the right PC all the same."""
    if not here and not runs_here(devkit_dir()):
        return (
            f"Not signing in: this PC ({socket.gethostname()}) does not run the scraper, and a "
            "login saved here is never used. Run this on the PC that does: the dashboard's "
            "message names it. If the scraper is about to move to this PC, add --here."
        )
    if in_use(profile):
        return (
            f"Not signing in yet: a scrape is running and has the {platform} browser profile "
            "open. Try again in a few minutes."
        )
    return ""
