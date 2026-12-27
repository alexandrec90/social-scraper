"""Copy new and changed operational rows into the lake.

Each dataset has a watermark (`export_watermarks`): the change-timestamp through which
it has been exported. A run reads rows past it in batches, drops any post whose text
matches a credential shape (`privacy.contains_secret` -- dropped, never uploaded),
merges each partition into every store (`archive.writer`; the local tree, then the
bucket when `ARCHIVE_BACKEND=s3`), and only then advances the watermark. A failure in
any store leaves the watermark where it was, so the next run retries the same rows --
the merge is idempotent, so a store that already took them takes them again unchanged.

An unwritable lake **degrades, never blocks** (`.claude/rules/data-lake.md`): the error
is returned in the result for the run artifact, and scraping carries on.

A scheduled `scrape` exports to a `Deadline` inside its cycle. Past it, a dataset is
**deferred**: no further partition is started, a wait for a partition's lock gives up,
and the watermark stays put, so the next run exports the same rows. That is a notice,
not an error -- nothing is wrong with the lake. On 2026-10-07 a `backfill export-full`
held the lake's locks while the 20:30 scrape exported, and an export bounded only by
each lock's own ten-minute timeout ran 35 minutes past its crawl, so the 21:00 fire
was skipped.

A bucket whose server fails or cannot be reached (`store.LakeUnavailable`) defers the
same way, and from the first such dataset on: the operational database keeps every row,
so a lake that is down costs lag, not data. Only an outage that outlasts
`runner.LAKE_DOWN_FAILS_AFTER` fails the scrape (`runner.judge_lake`).

A stored partition that is not Parquet (`writer.CorruptPartition`) is moved aside and
rebuilt (`Rebuild`): from another store's copy of it, then from the database, whose every
row is sent again. Neither is enough alone. An archive import writes straight to the lake
(`backfill.py`), so the database lacks its rows: on 2026-12-27 that was 7,682 of the
7,692 in one Reddit day. A partition that comes back with fewer rows than the catalog
recorded fails the dataset, once. Sending every row takes longer than one scheduled run
gets, so the count it is owed is kept in the database (`export_rebuilds`) until the run
that has sent the last row judges it. Kept in memory, it was lost with the run that was
cut off, and the next one reported 10 of 7,692 rows as a success (2026-12-27).
"""

from __future__ import annotations

import logging
from collections import defaultdict
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
from sqlalchemy import Table, select
from sqlalchemy.engine import Connection, Engine

from social_scraper.archive import datasets, manifest
from social_scraper.archive.lock import TIMEOUT_S, LockTimeout
from social_scraper.archive.manifest import DatasetSpec, ManifestError
from social_scraper.archive.store import LakeUnavailable, ObjectStore, StoreError, stores_for
from social_scraper.archive.writer import (
    CorruptPartition,
    VerifyError,
    WriteOptions,
    from_parquet,
    readable_copy,
    replace_unreadable,
    write_partition,
)
from social_scraper.config import Settings
from social_scraper.db import repository, schema
from social_scraper.models import as_utc
from social_scraper.privacy import contains_secret

log = logging.getLogger(__name__)

BATCH_ROWS = 20_000
# How a deferral for a bucket that took nothing reads (`ExportResult.lake_down`).
LAKE_DOWN = "lake not accepting writes"

# dataset -> (operational table, the column whose growth means "changed since")
SOURCES: dict[str, tuple[Table, str]] = {
    datasets.POSTS.name: (schema.posts, "updated_at"),
    datasets.MENTIONS.name: (schema.mentions, "updated_at"),
    datasets.ENGAGEMENT.name: (schema.engagement, "observed_at"),
    datasets.SYMBOLS.name: (schema.symbols, "updated_at"),
    datasets.SPORTS_POSTS.name: (schema.sports_posts, "updated_at"),
    datasets.SPORTS_MENTIONS.name: (schema.sports_mentions, "updated_at"),
    datasets.SPORTS_ENGAGEMENT.name: (schema.sports_engagement, "observed_at"),
    datasets.SPORTS_ENTITIES.name: (schema.sports_entities, "updated_at"),
    datasets.SPORTS_ENTITY_LEAGUES.name: (schema.sports_entity_leagues, "refreshed_at"),
    datasets.POLYMARKET_MARKETS.name: (schema.polymarket_markets, "updated_at"),
    datasets.POLYMARKET_PRICES.name: (schema.polymarket_prices, "observed_at"),
}


@dataclass
class DatasetExport:
    dataset: str
    rows: int = 0
    partitions: int = 0
    dropped_secrets: int = 0
    error: str | None = None
    # Why the rest of this dataset waits for the next run: the export ran out of time.
    deferred: str | None = None
    # "<store>: <key>" of each stored partition found unreadable, moved aside and rebuilt
    # (`Rebuild`). A notice: rows that did not come back are an `error`.
    repaired: list[str] = field(default_factory=list)


@dataclass
class ExportResult:
    datasets: list[DatasetExport] = field(default_factory=list)
    # Why the bucket took nothing this run (`LakeUnavailable`), or None if it answered.
    lake_down: str | None = None

    @property
    def ok(self) -> bool:
        return all(d.error is None for d in self.datasets)

    @property
    def deferred(self) -> list[str]:
        return [d.dataset for d in self.datasets if d.deferred]


Clock = Callable[[], datetime]


def _utcnow() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class Deadline:
    """When an export stops (`until`; None for never), read on `clock`."""

    until: datetime | None = None
    clock: Clock = _utcnow

    def passed(self) -> bool:
        return self.until is not None and self.clock() >= self.until

    def lock_wait_s(self) -> float:
        """How long a partition's lock may be waited for: the time left, never more
        than the lock's own timeout, and none once it has passed."""
        if self.until is None:
            return TIMEOUT_S
        return min(TIMEOUT_S, max(0.0, (self.until - self.clock()).total_seconds()))

    def deferral(self, why: str = "") -> str:
        return f"out of export time at {self.until:%H:%M:%S}Z" + (f" ({why})" if why else "")


NO_DEADLINE = Deadline()


def fetch_batch(
    conn: Connection, table: Table, ts_column: str, since: datetime | None, limit: int
) -> list[dict[str, Any]]:
    """Up to `limit` rows past `since`, never splitting rows that share a timestamp.

    One ingest stamps a whole batch with the same `updated_at`, so a plain LIMIT could
    stop halfway through it -- and the next `> watermark` read would skip the rest.
    When the page is full, rows at the last timestamp are held back for the next run;
    if the whole page is one timestamp, every row at it is returned.
    """
    rows = repository.rows_since(conn, table, ts_column, since, limit)
    if len(rows) < limit:
        return rows
    last = rows[-1][ts_column]
    head = [r for r in rows if r[ts_column] != last]
    if head:
        return head
    col = table.c[ts_column]
    return [dict(r._mapping) for r in conn.execute(select(table).where(col == last))]


def lake_rows(spec: DatasetSpec, rows: list[dict[str, Any]]) -> tuple[list[dict], int]:
    """Rows projected onto `spec`, with secret-bearing posts removed. `(rows, dropped)`."""
    out, dropped = [], 0
    check = spec in datasets.TEXT
    for row in rows:
        if check and contains_secret(row.get("title"), row.get("body"), row.get("url")):
            dropped += 1
            continue
        out.append(datasets.to_lake_row(spec, row))
    return out, dropped


def export_dataset(
    engine: Engine,
    stores: Sequence[ObjectStore],
    spec: DatasetSpec,
    now: datetime,
    batch: int = BATCH_ROWS,
    deadline: Deadline = NO_DEADLINE,
) -> DatasetExport:
    """Export `spec`'s rows past its watermark. Past `deadline`, the rest is `deferred`."""
    table, ts_column = SOURCES[spec.name]
    report = DatasetExport(spec.name)
    rebuild = Rebuild(engine, stores, spec, report, now)
    while True:
        with engine.connect() as conn:
            rows = fetch_batch(
                conn, table, ts_column, repository.get_watermark(conn, spec.name), batch
            )
        if not rows:
            break
        out, dropped = lake_rows(spec, rows)
        groups: dict[str, list[dict]] = defaultdict(list)
        for row in out:
            groups[spec.partition_of(row)].append(row)
        try:
            report.deferred = _write_groups(stores, spec, groups, now, deadline)
        except CorruptPartition as exc:
            rebuild.recover(exc)
            continue  # this batch again, or the first one after the rewind
        if report.deferred:
            break  # the watermark stays: the next run exports these rows again
        with engine.begin() as conn:
            repository.set_watermark(conn, spec.name, as_utc(rows[-1][ts_column]), now)
        report.rows += len(out)
        report.partitions += len(groups)
        report.dropped_secrets += dropped
        # No "short page means done" shortcut: `fetch_batch` returns a short page when
        # it holds back a split timestamp, and stopping there would strand those rows.
    if not report.deferred:  # else the rows that are missing may be the ones still to send
        report.error = rebuild.shortfall()
    return report


@dataclass
class Rebuild:
    """Brings back the partitions one dataset's export finds unreadable."""

    engine: Engine
    stores: Sequence[ObjectStore]
    spec: DatasetSpec
    report: DatasetExport
    now: datetime

    def recover(self, exc: CorruptPartition) -> None:
        """Put another store's copy in the unreadable object's place, and rewind the
        watermark so every row of the database is merged over it.

        The copy brings the rows an import wrote, which the database never had; the
        database brings whatever the copy missed. Everything that can fail comes before
        the object is moved, so a bucket that is down leaves it for the next run to meet.
        So does writing down the rows it is owed: once it is moved, nothing else tells
        the run that finishes the rebuild that there was one.

        One rewind a run is enough. The pass after it sends every row, and a partition
        found unreadable during it has taken none of them yet -- writing one would have
        read it. The same object twice means replacing it did not take, and fails the
        dataset rather than looping.
        """
        where = f"{exc.store}: {exc.key}"
        if where in self.report.repaired:
            raise exc
        store = next(s for s in self.stores if s.name == exc.store)
        rows = self._catalogued(store, exc.key)
        copy = readable_copy((s for s in self.stores if s is not store), exc.key)
        with self.engine.begin() as conn:
            repository.owe_rebuild(conn, self.spec.name, store.name, exc.key, rows, self.now)
            if not self.report.repaired:
                repository.clear_watermark(conn, self.spec.name)
        replace_unreadable(store, exc.key, copy)
        self.report.repaired.append(where)
        source = "the database alone" if copy is None else "another store's copy and the database"
        log.warning(
            "export of %s: %s; the catalog recorded %d rows -- moved aside, rebuilding it from %s",
            self.spec.name,
            exc,
            rows,
            source,
        )

    def shortfall(self) -> str | None:
        """The rebuilt partitions that hold fewer rows than the catalog recorded, or None.

        Asked once every row has been sent, about each rebuild since the last time, this
        run's or one an earlier run was cut off in. Each is judged once: what is owed is
        forgotten with the answer. A store no longer configured cannot be asked, so its
        partitions stay owed.
        """
        by_name = {s.name: s for s in self.stores}
        with self.engine.connect() as conn:
            owed = repository.owed_rebuilds(conn, self.spec.name)
        judged = [
            (name, key, rows, _rows_held(by_name[name], key))
            for name, key, rows in owed
            if name in by_name
        ]
        if not judged:
            return None
        short = [
            f"{name}: {key} holds {held} of {rows} rows"
            for name, key, rows, held in judged
            if held < rows
        ]
        error = None
        if short:
            error = (
                "rebuilt short, with no other copy of the missing rows"
                f" (an archive import's are not in the database; run it again): {', '.join(short)}"
            )
            # Before it is forgotten: a run killed here has still said it.
            log.warning("export of %s: %s", self.spec.name, error)
        with self.engine.begin() as conn:
            for name, key, _, _ in judged:
                repository.settle_rebuild(conn, self.spec.name, name, key)
        return error

    def _catalogued(self, store: ObjectStore, key: str) -> int:
        """The rows `store`'s catalog records for the partition at `key`; 0 if none."""
        partitions = (manifest.load(store, self.spec.name) or {}).get("partitions") or {}
        return int((partitions.get(key) or {}).get("rows", 0))


def _rows_held(store: ObjectStore, key: str) -> int:
    """The rows in the object at `key` itself; 0 if it is missing or unreadable. Not the
    catalog's count, which is still the old one for a partition nothing rewrote."""
    data = readable_copy([store], key)
    return 0 if data is None else from_parquet(data).num_rows


def _write_groups(
    stores: Sequence[ObjectStore],
    spec: DatasetSpec,
    groups: dict[str, list[dict]],
    now: datetime,
    deadline: Deadline,
) -> str | None:
    """Write each partition to each store. Why the rest was deferred, or None when all of
    it was written."""
    for part, group in groups.items():
        for store in stores:
            if deadline.passed():
                return deadline.deferral()
            wait = deadline.lock_wait_s()
            try:
                write_partition(store, spec, part, group, now, WriteOptions(wait_s=wait))
            except LockTimeout as exc:
                if wait >= TIMEOUT_S:
                    raise  # the lock's own timeout, not the deadline: a real failure
                return deadline.deferral(str(exc))
    return None


def export_all(
    engine: Engine,
    stores: Sequence[ObjectStore],
    now: datetime,
    deadline: Deadline = NO_DEADLINE,
) -> ExportResult:
    """Export every dataset to every store; one failing dataset does not stop the others.

    Past `deadline`, every dataset not yet done is deferred to the next run. So is every
    one from the first the bucket's server fails (`LakeUnavailable`): the rest are not
    tried, since each would spend botocore's retries reaching the same answer."""
    result = ExportResult()
    for spec in datasets.ALL:
        if result.lake_down:
            result.datasets.append(DatasetExport(spec.name, deferred=result.lake_down))
            continue
        try:
            report = export_dataset(engine, stores, spec, now, deadline=deadline)
        except LakeUnavailable as exc:
            result.lake_down = f"{LAKE_DOWN}: {exc}"
            log.warning("export of %s and the rest deferred: %s", spec.name, result.lake_down)
            report = DatasetExport(spec.name, deferred=result.lake_down)
        # StoreError is an OSError: an unreachable or refusing bucket fails like a full disk.
        except (OSError, VerifyError, ManifestError, pa.ArrowException) as exc:
            log.warning("export of %s failed: %s", spec.name, exc)
            report = DatasetExport(spec.name, error=f"{type(exc).__name__}: {exc}")
        if report.deferred:
            log.warning("export of %s deferred to the next run: %s", spec.name, report.deferred)
        result.datasets.append(report)
    return result


def export_to_lake(
    engine: Engine,
    settings: Settings,
    now: datetime,
    client: Any = None,
    until: datetime | None = None,
) -> ExportResult:
    """`export_all` into the stores `settings` configure (`client`: an S3 client to use),
    stopping at `until` when given.

    A bucket that cannot even be configured fails every dataset rather than raising, so
    a run still writes its report and `scrape` still exits 1.
    """
    try:
        stores = stores_for(settings, client)
    except StoreError as exc:
        log.warning("lake export not configured: %s", exc)
        error = f"{type(exc).__name__}: {exc}"
        return ExportResult([DatasetExport(spec.name, error=error) for spec in datasets.ALL])
    return export_all(engine, stores, now, Deadline(until))
