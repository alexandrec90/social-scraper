"""`checks/rebuild_rows.py`: the measure behind `rebuild-keeps-every-row.toml`."""

from __future__ import annotations

import importlib.util
import sys
import tomllib
from datetime import UTC, datetime
from pathlib import Path

import pytest
from conftest import NOW
from sqlalchemy import create_engine

from social_scraper.archive import datasets
from social_scraper.archive.store import LakeUnavailable, LocalStore
from social_scraper.archive.writer import write_partition
from social_scraper.db import schema
from social_scraper.export import lake_rows
from social_scraper.models import AuthorInfo, Post
from social_scraper.pipeline import Ingestor

SCRIPT = Path(__file__).resolve().parent.parent / "checks" / "rebuild_rows.py"


@pytest.fixture
def check(monkeypatch):
    monkeypatch.setattr(sys, "path", list(sys.path))
    spec = importlib.util.spec_from_file_location("rebuild_rows", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, module)  # its dataclass looks itself up
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def install(check, tmp_path, universe):
    """A collector's checkout: a database with one post of the day, and a lake whose
    partitions of that day also hold a row the database never had."""
    root = tmp_path / "install"
    root.mkdir()
    url = f"sqlite:///{(root / 'db.sqlite').as_posix()}"
    (root / ".env").write_text(f"DATABASE_URL={url}\nARCHIVE_ROOT=lake\n", encoding="utf-8")
    engine = create_engine(url)
    schema.create_all(engine)
    post = Post(
        platform=check.PLATFORM,
        external_id="scraped",
        kind="submission",
        channel="stocks",
        created_at=datetime(2026, 8, 4, 12, tzinfo=UTC),
        author=AuthorInfo(name="someone"),
        title="$NVDA",
        body="calls",
    )
    Ingestor(engine, universe, lambda: NOW).ingest([post])
    for spec in check.SPECS:
        rows, _ = lake_rows(spec, check.database_rows(engine, spec))
        rows.append({**rows[0], "external_id": "imported"})
        write_partition(LocalStore(root / "lake"), spec, spec.partition_of(rows[0]), rows, NOW)
    engine.dispose()
    return root


def test_main_measures_the_partitions_and_leaves_the_lake_alone(
    check, install, tmp_path, capsys, monkeypatch
):
    # Exported settings, as CI's Postgres job has, name some other database and lake.
    monkeypatch.setenv("DATABASE_URL", "sqlite://")
    monkeypatch.setenv("ARCHIVE_ROOT", "elsewhere")
    lake = {p: p.read_bytes() for p in (install / "lake").rglob("*.parquet")}
    assert check.main(["--install", str(install), "--work", str(tmp_path)]) == 0
    out = capsys.readouterr().out.splitlines()
    assert out[-5:] == [
        "rows_held = 4",
        "rows_lost = 0",
        "short_unsaid = 0",
        "cut_rows_lost = 2",
        "cut_not_said_once = 0",
    ]
    assert {p: p.read_bytes() for p in (install / "lake").rglob("*.parquet")} == lake


def test_a_rebuild_without_the_copys_rows_is_counted(check, install, tmp_path):
    engine = create_engine(f"sqlite:///{(install / 'db.sqlite').as_posix()}")
    store = LocalStore(install / "lake")
    part = check.read_partition(engine, [store], datasets.POSTS)
    engine.dispose()
    assert check.rebuild(part, tmp_path / "with", with_copy=True) == (0, 0)
    assert check.rebuild(part, tmp_path / "without", with_copy=False) == (1, 1)
    assert check.rebuild(part, tmp_path / "cut", with_copy=False, cut=True) == (1, 1)


def test_a_cut_that_never_came_is_an_error_not_a_pass(check, install, tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{(install / 'db.sqlite').as_posix()}")
    part = check.read_partition(engine, [LocalStore(install / "lake")], datasets.POSTS)
    engine.dispose()
    monkeypatch.setattr(check, "cut_once_aside", lambda *a: check.NO_DEADLINE)
    with pytest.raises(SystemExit, match="not cut short"):
        check.rebuild(part, tmp_path, with_copy=False, cut=True)


def test_a_bucket_that_is_off_is_replaced_by_the_local_copy(check, install, capsys):
    class Off(LocalStore):
        def get_bytes(self, key):
            raise LakeUnavailable("InternalError")

    engine = create_engine(f"sqlite:///{(install / 'db.sqlite').as_posix()}")
    stores = [LocalStore(install / "lake"), Off(install / "bucket")]
    part = check.read_partition(engine, stores, datasets.POSTS)
    engine.dispose()
    assert part.copy == part.local
    assert "did not answer" in capsys.readouterr().out


def test_a_database_without_the_day_is_an_error_not_a_pass(check, engine, tmp_path):
    with pytest.raises(SystemExit, match="no reddit row"):
        check.read_partition(engine, [LocalStore(tmp_path)], datasets.POSTS)


@pytest.mark.parametrize(
    ("name", "measures"),
    [
        ("rebuild-keeps-every-row", {"rows_held", "rows_lost", "short_unsaid"}),
        ("cut-rebuild-says-short", {"rows_held", "cut_rows_lost", "cut_not_said_once"}),
    ],
)
def test_the_bounds_name_what_the_script_prints(name, measures):
    bounds = tomllib.loads(SCRIPT.with_name(f"{name}.toml").read_text("utf-8"))
    assert set(bounds["measure"]) == measures
