"""`checks/export_after_upgrade.py`: the measure behind `export-after-upgrade.toml`."""

from __future__ import annotations

import importlib.util
import sys
import tomllib
from datetime import UTC, datetime
from pathlib import Path

import pytest
from conftest import NOW
from sqlalchemy import create_engine

from social_scraper.db import schema
from social_scraper.models import REDDIT, AuthorInfo, Post
from social_scraper.pipeline import Ingestor

SCRIPT = Path(__file__).resolve().parent.parent / "checks" / "export_after_upgrade.py"


@pytest.fixture
def check(monkeypatch):
    monkeypatch.setattr(sys, "path", list(sys.path))
    # Imported by the script under its bare name: dropped again after the test.
    monkeypatch.delitem(sys.modules, "rebuild_rows", raising=False)
    spec = importlib.util.spec_from_file_location("export_after_upgrade", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    sys.modules.pop("rebuild_rows", None)


def make_install(root: Path, universe, posts: int) -> Path:
    """A collector's checkout whose database holds `posts` posts of the measured day."""
    root.mkdir()
    url = f"sqlite:///{(root / 'db.sqlite').as_posix()}"
    (root / ".env").write_text(f"DATABASE_URL={url}\n", encoding="utf-8")
    engine = create_engine(url)
    schema.create_all(engine)
    Ingestor(engine, universe, lambda: NOW).ingest(
        [
            Post(
                platform=REDDIT,
                external_id=f"p{n}",
                kind="submission",
                channel="stocks",
                created_at=datetime(2026, 8, 4, 12, tzinfo=UTC),
                author=AuthorInfo(name="someone"),
                title="$NVDA",
                body="calls",
            )
            for n in range(posts)
        ]
    )
    engine.dispose()
    return root


def test_export_works_on_the_database_the_previous_release_left(check, universe, tmp_path, capsys):
    install = make_install(tmp_path / "install", universe, posts=2)
    assert check.main(["--install", str(install), "--work", str(tmp_path)]) == 0
    assert capsys.readouterr().out.splitlines()[-3:] == [
        "posts_held = 2",
        "posts_not_exported = 0",
        "export_exit = 0",
    ]


def test_a_database_without_the_day_measures_nothing(check, universe, tmp_path, capsys):
    install = make_install(tmp_path / "install", universe, posts=0)
    assert check.main(["--install", str(install), "--work", str(tmp_path)]) == 0
    assert "posts_held = 0" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("output", "rows"),
    [
        ("social_scraper_posts: 10 rows, 1 partitions", 10),
        ("social_scraper_posts: OSError: disk full", 0),
        ("", 0),
    ],
)
def test_exported_rows_reads_what_export_prints(check, output, rows):
    assert check.exported_rows(output) == rows


def test_the_bounds_name_what_the_script_prints():
    bounds = tomllib.loads(SCRIPT.with_name("export-after-upgrade.toml").read_text("utf-8"))
    assert set(bounds["measure"]) == {"posts_held", "posts_not_exported", "export_exit"}
