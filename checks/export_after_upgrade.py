"""Measure `checks/export-after-upgrade.toml`: does `social-scraper export` work on the
database an earlier release left, before any scrape has touched it?

Copies one real Reddit day of posts from the collector's database, which it only reads, to
a scratch database without `export_rebuilds`, the table #260 added. Then it runs this
checkout's `export` command on it, with a scratch lake and no bucket.

Run with the installed `.venv`'s Python, since it needs the project's libraries.
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from rebuild_rows import InstallSettings, database_rows
from sqlalchemy import create_engine, insert

from social_scraper.archive import datasets
from social_scraper.db import schema
from social_scraper.export import SOURCES

CHECKOUT = Path(__file__).resolve().parent.parent
DONE = f"{datasets.POSTS.name}: "


def exported_rows(output: str) -> int:
    """The posts `export` printed that it sent, 0 if it never got as far as saying."""
    for line in output.splitlines():
        if line.startswith(DONE) and line.removeprefix(DONE).split()[0].isdigit():
            return int(line.removeprefix(DONE).split()[0])
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--install", type=Path, required=True, help="the collector's checkout")
    parser.add_argument("--work", type=Path, required=True, help="a scratch folder")
    args = parser.parse_args(argv)
    source = create_engine(InstallSettings(_env_file=args.install / ".env").database_url)
    rows = database_rows(source, datasets.POSTS)
    source.dispose()
    with tempfile.TemporaryDirectory(dir=args.work) as scratch:
        root = Path(scratch)
        url = f"sqlite:///{(root / 'db.sqlite').as_posix()}"
        engine = create_engine(url)
        schema.create_all(engine)
        with engine.begin() as conn:
            schema.export_rebuilds.drop(conn)
            if rows:
                conn.execute(insert(SOURCES[datasets.POSTS.name][0]), rows)
        engine.dispose()
        env = os.environ | {
            "DATABASE_URL": url,
            "ARCHIVE_ROOT": str(root / "lake"),
            "ARCHIVE_BACKEND": "local",
            "PYTHONPATH": str(CHECKOUT),
        }
        done = subprocess.run(
            [sys.executable, "-m", "social_scraper", "export"],
            cwd=root,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
    if done.returncode:
        print("\n".join(done.stderr.splitlines()[-5:]))
    print(f"posts_held = {len(rows)}")
    print(f"posts_not_exported = {len(rows) - exported_rows(done.stdout)}")
    print(f"export_exit = {done.returncode}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
