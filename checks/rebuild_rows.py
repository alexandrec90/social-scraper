"""Measure `checks/rebuild-keeps-every-row.toml` and `checks/cut-rebuild-says-short.toml`:
does an unreadable partition come back whole, and is it said when it does not?

Takes real partitions of the collector's lake that hold both scraped and imported rows,
their copies in the bucket and the database's rows for them, and only reads all three. In a
scratch folder it fills the local copy with zeros, as the power loss of 2026-11-12 did,
runs this checkout's export over it, and counts the rows that did not come back: once
beside the bucket's copy, once with no other copy, and once with no other copy and a first
export that runs out of time as soon as the damaged file is moved aside.

Run with the installed `.venv`'s Python, since it needs the project's libraries.
"""

from __future__ import annotations

import argparse
import sys
import tempfile
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pydantic_settings import BaseSettings, PydanticBaseSettingsSource
from sqlalchemy import create_engine, insert, select
from sqlalchemy.engine import Engine

from social_scraper.archive import datasets, manifest
from social_scraper.archive.manifest import DatasetSpec
from social_scraper.archive.store import (
    LakeUnavailable,
    LocalStore,
    ObjectStore,
    stores_for,
)
from social_scraper.archive.writer import CORRUPT_SUFFIX, PART_FILE, from_parquet
from social_scraper.config import Settings
from social_scraper.db import schema
from social_scraper.export import NO_DEADLINE, SOURCES, Deadline, export_dataset

PLATFORM, DAY = "reddit", date(2026, 8, 4)
SPECS = (datasets.POSTS, datasets.MENTIONS)


class InstallSettings(Settings):
    """`Settings` where the install's `.env` beats the environment: a `DATABASE_URL` this
    process happens to export is not the database of the checkout `--install` names."""

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        return init_settings, dotenv_settings, env_settings, file_secret_settings


@dataclass(frozen=True)
class Partition:
    """One real partition: the lake's bytes, the bucket's, and the database's rows."""

    spec: DatasetSpec
    key: str
    local: bytes
    copy: bytes
    rows: list[dict[str, Any]]


def keys_of(spec: DatasetSpec, data: bytes) -> set[tuple]:
    table = from_parquet(data).select(list(spec.key_columns))
    return {tuple(row.values()) for row in table.to_pylist()}


def cut_once_aside(store: LocalStore, key: str, now: datetime) -> Deadline:
    """An export's deadline that passes the moment the object at `key` is moved aside."""
    aside = store.path(key + CORRUPT_SUFFIX)
    return Deadline(now, lambda: now if aside.exists() else now - timedelta(hours=1))


def rebuild(part: Partition, work: Path, with_copy: bool, cut: bool = False) -> tuple[int, int]:
    """`(rows lost, exports that failed)` once `part`'s local copy is zeroed and the
    database's rows for it are exported. With `cut`, by three exports, of which the first
    runs out of time halfway through the rebuild."""
    broken, other = LocalStore(work / "lake"), LocalStore(work / "bucket")
    held = keys_of(part.spec, part.local)
    now = datetime.now(UTC)
    entry = manifest.partition_entry(len(held), now, now, now)
    stores: list[ObjectStore] = [broken]
    broken.put_bytes(part.key, bytes(len(part.local)))
    if with_copy:
        stores.append(other)
        other.put_bytes(part.key, part.copy)
    for store in stores:
        manifest.write(store, part.spec, {part.key: entry}, now)
    engine = create_engine("sqlite://")
    schema.create_all(engine)
    with engine.begin() as conn:
        conn.execute(insert(SOURCES[part.spec.name][0]), part.rows)
    deadlines = [NO_DEADLINE]
    if cut:
        deadlines = [cut_once_aside(broken, part.key, now), NO_DEADLINE, NO_DEADLINE]
    reports = [export_dataset(engine, stores, part.spec, now, deadline=d) for d in deadlines]
    engine.dispose()
    if cut and not reports[0].deferred:
        raise SystemExit(f"{part.key}: the first export was not cut short")
    lost = len(held - keys_of(part.spec, broken.get_bytes(part.key)))
    return lost, sum(report.error is not None for report in reports)


def database_rows(engine: Engine, spec: DatasetSpec) -> list[dict[str, Any]]:
    table = SOURCES[spec.name][0]
    start = datetime.combine(DAY, time(), UTC)
    day = select(table).where(
        table.c.platform == PLATFORM,
        table.c.created_at >= start,
        table.c.created_at < start + timedelta(days=1),
    )
    with engine.connect() as conn:
        return [dict(row._mapping) for row in conn.execute(day)]


def read_partition(engine: Engine, stores: list[ObjectStore], spec: DatasetSpec) -> Partition:
    rows = database_rows(engine, spec)
    if not rows:
        raise SystemExit(f"{spec.name}: the database has no {PLATFORM} row of {DAY}")
    key = f"{spec.partition_of(datasets.to_lake_row(spec, rows[0]))}/{PART_FILE}"
    local = stores[0].get_bytes(key)
    try:
        copy = stores[-1].get_bytes(key)
    except LakeUnavailable as exc:
        # The pool being off is not what this measures.
        print(f"the bucket did not answer, so its copy is taken to be the local one: {exc}")
        copy = local
    return Partition(spec, key, local, copy, rows)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--install", type=Path, required=True, help="the collector's checkout")
    parser.add_argument("--work", type=Path, required=True, help="a scratch folder")
    args = parser.parse_args(argv)
    settings = InstallSettings(_env_file=args.install / ".env")
    # Relative in `.env`, against the checkout the scraper runs from.
    settings.archive_root = args.install / settings.archive_root
    engine = create_engine(settings.database_url)
    stores = stores_for(settings)
    held = lost = unsaid = cut_lost = cut_unsaid = 0
    for spec in SPECS:
        part = read_partition(engine, stores, spec)
        rows = len(keys_of(spec, part.local))
        with tempfile.TemporaryDirectory(dir=args.work) as scratch:
            gone, _ = rebuild(part, Path(scratch) / "copy", with_copy=True)
            alone, said = rebuild(part, Path(scratch) / "alone", with_copy=False)
            late, late_said = rebuild(part, Path(scratch) / "cut", with_copy=False, cut=True)
        print(f"{part.key}: held {rows}, the database has {len(part.rows)}; lost {gone} beside")
        print(f"  the bucket's copy, {alone} with no copy (exports that failed: {said}),")
        print(f"  {late} with no copy and the first of 3 exports cut (that failed: {late_said})")
        held, lost, cut_lost = held + rows, lost + gone, cut_lost + late
        unsaid += alone > 0 and not said
        cut_unsaid += late > 0 and late_said != 1
    print(f"rows_held = {held}")
    print(f"rows_lost = {lost}")
    print(f"short_unsaid = {unsaid}")
    print(f"cut_rows_lost = {cut_lost}")
    print(f"cut_not_said_once = {cut_unsaid}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
