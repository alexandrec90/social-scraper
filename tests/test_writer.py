import time
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from conftest import NOW

from social_scraper.archive import manifest, writer
from social_scraper.archive.lock import TIMEOUT_S, LockTimeout
from social_scraper.archive.manifest import DatasetSpec
from social_scraper.archive.store import LocalStore
from social_scraper.archive.writer import (
    CORRUPT_SUFFIX,
    KEEP_EXISTING,
    PART_FILE,
    STAGED_SUFFIX,
    CorruptPartition,
    PartitionResult,
    VerifyError,
    WriteOptions,
    readable_copy,
    replace_unreadable,
    from_parquet,
    merge,
    to_parquet,
    write_partition,
)

TS = pa.timestamp("us", tz="UTC")
SPEC = DatasetSpec(
    name="social_scraper_demo",
    ts_column="created_at",
    key_columns=("id",),
    schema=pa.schema([("id", pa.string()), ("created_at", TS), ("score", pa.int64())]),
    partition_of=lambda row: "demo/dt=x",
)


def rows(*items):
    return [
        {"id": i, "created_at": NOW + timedelta(minutes=n), "score": s}
        for n, (i, s) in enumerate(items)
    ]


def test_merge_new_rows_win():
    old = pa.Table.from_pylist(rows(("a", 1), ("b", 1)), schema=SPEC.schema)
    new = pa.Table.from_pylist(rows(("b", 9), ("c", 9)), schema=SPEC.schema)
    merged = merge(old, new, ("id",))
    got = {r["id"]: r["score"] for r in merged.to_pylist()}
    assert got == {"a": 1, "b": 9, "c": 9}
    assert merge(None, new, ("id",)) is new


def test_merge_keep_existing_only_adds_new_keys():
    old = pa.Table.from_pylist(rows(("a", 1), ("b", 1)), schema=SPEC.schema)
    new = pa.Table.from_pylist(rows(("b", 9), ("c", 9)), schema=SPEC.schema)
    merged = merge(old, new, ("id",), keep_existing=True)
    assert {r["id"]: r["score"] for r in merged.to_pylist()} == {"a": 1, "b": 1, "c": 9}
    assert merge(None, new, ("id",), keep_existing=True) is new


def test_a_bounded_wait_for_a_held_partition_gives_up_before_writing(tmp_path):
    store = LocalStore(tmp_path)
    lock = store.lock_path(f"demo/dt=x/{PART_FILE}")
    lock.parent.mkdir(parents=True, exist_ok=True)
    lock.write_text("another writer")
    with pytest.raises(LockTimeout):
        write_partition(store, SPEC, "demo/dt=x", rows(("a", 1)), NOW, WriteOptions(wait_s=0))
    assert not (tmp_path / "demo" / "dt=x" / PART_FILE).exists()
    assert manifest.load(store, SPEC.name) is None
    assert writer.DEFAULT_WRITE == WriteOptions(keep_existing=False, wait_s=TIMEOUT_S)


def test_write_partition_takes_a_table_and_can_keep_stored_rows(tmp_path):
    store = LocalStore(tmp_path)
    write_partition(store, SPEC, "demo/dt=x", rows(("a", 1)), NOW)
    # Columns out of order, as a spool hands them back: selected into the spec's order.
    table = pa.Table.from_pylist(rows(("a", 7), ("b", 7)), schema=SPEC.schema)
    table = table.select(["score", "id", "created_at"])
    result = write_partition(store, SPEC, "demo/dt=x", table, NOW, KEEP_EXISTING)
    assert result.rows == 2
    got = {r["id"]: r["score"] for r in pq.read_table(tmp_path / result.key).to_pylist()}
    assert got == {"a": 1, "b": 7}


class CorruptReadBack(LocalStore):
    """A store whose staged objects read back empty: the write did not land as meant."""

    def get_bytes(self, key):
        data = super().get_bytes(key)
        if key.endswith(STAGED_SUFFIX):
            return to_parquet(from_parquet(data).slice(0, 0))
        return data


class VanishingReadBack(LocalStore):
    def get_bytes(self, key):
        if key.endswith(STAGED_SUFFIX):
            raise KeyError(key)
        return super().get_bytes(key)


def test_write_partition_writes_merges_and_catalogs(tmp_path):
    store = LocalStore(tmp_path)
    first = write_partition(store, SPEC, "demo/dt=x", rows(("a", 1), ("b", 2)), NOW)
    assert isinstance(first, PartitionResult)
    assert first.key == f"demo/dt=x/{PART_FILE}" and first.rows == 2
    second = write_partition(store, SPEC, "demo/dt=x", rows(("b", 5), ("c", 6)), NOW)
    assert second.rows == 3
    table = pq.read_table(tmp_path / second.key)
    assert {r["id"]: r["score"] for r in table.to_pylist()} == {"a": 1, "b": 5, "c": 6}
    entry = manifest.load(store, SPEC.name)["partitions"][second.key]
    assert entry["rows"] == 3
    assert entry["min_ts"] == NOW.isoformat()
    assert sorted(p.name for p in (tmp_path / "demo/dt=x").iterdir()) == [PART_FILE]


def test_duplicate_keys_in_one_batch_are_refused(tmp_path):
    with pytest.raises(VerifyError):
        write_partition(LocalStore(tmp_path), SPEC, "demo/dt=x", rows(("a", 1), ("a", 2)), NOW)
    assert not (tmp_path / "demo/dt=x" / PART_FILE).exists()


def test_failed_read_back_leaves_the_old_file(tmp_path):
    write_partition(LocalStore(tmp_path), SPEC, "demo/dt=x", rows(("a", 1)), NOW)
    with pytest.raises(VerifyError, match="read-back"):
        write_partition(CorruptReadBack(tmp_path), SPEC, "demo/dt=x", rows(("b", 2)), NOW)
    assert pq.read_table(tmp_path / "demo/dt=x" / PART_FILE).num_rows == 1
    assert not (tmp_path / "demo/dt=x" / (PART_FILE + ".tmp")).exists()
    # Not catalogued either: the manifest still describes the one-row file.
    entry = manifest.load(LocalStore(tmp_path), SPEC.name)["partitions"]
    assert entry[f"demo/dt=x/{PART_FILE}"]["rows"] == 1


def test_a_staged_object_gone_on_read_back_is_a_verify_error(tmp_path):
    with pytest.raises(VerifyError, match="gone on read-back"):
        write_partition(VanishingReadBack(tmp_path), SPEC, "demo/dt=x", rows(("a", 1)), NOW)
    assert not (tmp_path / "demo/dt=x" / PART_FILE).exists()


def test_older_file_without_a_new_column_still_merges(tmp_path):
    narrow = pa.schema([("id", pa.string()), ("created_at", TS)])
    path = tmp_path / "demo/dt=x" / PART_FILE
    path.parent.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist([{"id": "old", "created_at": NOW}], schema=narrow), path)
    result = write_partition(LocalStore(tmp_path), SPEC, "demo/dt=x", rows(("new", 1)), NOW)
    table = pq.read_table(path).to_pylist()
    assert result.rows == 2
    assert {r["id"]: r["score"] for r in table} == {"old": None, "new": 1}


def test_concurrent_writers_never_drop_each_others_catalog_entries(tmp_path, monkeypatch):
    """Regression: the live export and a backfill each loaded the catalog, added their
    partition and wrote it back; whichever wrote second erased the other's entry
    (2026-10-06: two of 4,018 backfilled days went missing from the posts catalog)."""
    real_write = manifest.write

    def slow_write(*args, **kwargs):
        time.sleep(0.3)  # widen the load -> write window so both writers are inside it
        return real_write(*args, **kwargs)

    monkeypatch.setattr(manifest, "write", slow_write)

    def write(part):
        return write_partition(LocalStore(tmp_path), SPEC, part, rows((part, 1)), NOW)

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(write, f"demo/dt={d}") for d in "ab"]
        for future in futures:
            future.result()  # re-raises a writer's error here
    listed = manifest.load(LocalStore(tmp_path), SPEC.name)["partitions"]
    assert set(listed) == {f"demo/dt=a/{PART_FILE}", f"demo/dt=b/{PART_FILE}"}
    # The locks are released, not left behind for the next writer to wait on.
    assert not list(tmp_path.rglob("*.lock"))


KEY = f"demo/dt=x/{PART_FILE}"
ZEROS = b"\0" * 64  # what a power loss left of four partitions on 2026-11-12


def test_an_unreadable_stored_partition_is_named_and_left_in_place(tmp_path):
    store = LocalStore(tmp_path)
    store.put_bytes(KEY, ZEROS)
    # Twice: a caller that cannot rebuild it, run again, must not start it afresh.
    for _ in range(2):
        with pytest.raises(CorruptPartition, match="unreadable") as caught:
            write_partition(store, SPEC, "demo/dt=x", rows(("a", 1)), NOW)
    assert (caught.value.store, caught.value.key) == (str(tmp_path), KEY)
    assert store.get_bytes(KEY) == ZEROS
    assert manifest.load(store, SPEC.name) is None


def test_replace_unreadable_moves_the_object_aside_and_puts_the_copy_there(tmp_path):
    store = LocalStore(tmp_path)
    copy = to_parquet(pa.Table.from_pylist(rows(("a", 1)), schema=SPEC.schema))
    store.put_bytes(KEY, ZEROS)
    replace_unreadable(store, KEY, copy)
    assert store.get_bytes(KEY + CORRUPT_SUFFIX) == ZEROS
    assert store.get_bytes(KEY) == copy
    # With no copy, the next write starts the partition afresh.
    replace_unreadable(store, KEY, None)
    with pytest.raises(KeyError):
        store.get_bytes(KEY)
    write_partition(store, SPEC, "demo/dt=x", rows(("b", 2)), NOW)
    assert from_parquet(store.get_bytes(KEY)).num_rows == 1


def test_a_store_that_cannot_take_the_copy_keeps_the_unreadable_object(tmp_path):
    class Full(LocalStore):
        def put_bytes(self, key, data):
            raise OSError("no space left on device")

    LocalStore(tmp_path).put_bytes(KEY, ZEROS)
    with pytest.raises(OSError, match="no space"):
        replace_unreadable(Full(tmp_path), KEY, b"copy")
    assert LocalStore(tmp_path).get_bytes(KEY) == ZEROS


def test_readable_copy_skips_a_store_without_one_or_with_a_damaged_one(tmp_path):
    empty, damaged, good = (LocalStore(tmp_path / n) for n in ("empty", "damaged", "good"))
    damaged.put_bytes(KEY, ZEROS)
    write_partition(good, SPEC, "demo/dt=x", rows(("a", 1)), NOW)
    assert readable_copy([empty, damaged, good], KEY) == good.get_bytes(KEY)
    assert readable_copy([empty, damaged], KEY) is None


def test_a_corrupt_partition_is_a_verify_error_to_a_caller_that_cannot_rebuild_it():
    assert issubclass(CorruptPartition, VerifyError)


def test_parquet_bytes_round_trip():
    table = pa.Table.from_pylist(rows(("a", 1)), schema=SPEC.schema)
    assert from_parquet(to_parquet(table)).equals(table)


def test_result_and_error_types():
    result = writer.PartitionResult("k", 1, NOW, NOW)
    assert result.rows == 1
    assert issubclass(writer.VerifyError, RuntimeError)
