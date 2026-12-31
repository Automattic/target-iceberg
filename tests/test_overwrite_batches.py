from __future__ import annotations

import io
import json
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.types import StringType
from singer_sdk.exceptions import InvalidRecord

from target_iceberg import sinks
from target_iceberg.target import TargetIceberg

# Two records a batch, so that a stream of five is written in three batches.
CONFIG = {"db_name": "test_db", "prod": True, "overwrite_data_for_streams": '["users"]', "max_batch_size": 2,
          "skip_add_synced_field": True}
SCHEMA = {"type": "object", "properties": {"id": {"type": "string"}, "name": {"type": "string"}}}
CHANGED_SCHEMA = {"type": "object", "properties": {"id": {"type": "integer"}, "name": {"type": "string"},
                                                   "active": {"type": "boolean"}}}


@pytest.fixture
def warehouse(tmp_path) -> Path:
    return tmp_path / "warehouse"


@pytest.fixture(autouse=True)
def staging(tmp_path, monkeypatch) -> Path:
    """The local directory the sink stages batches under."""
    staging = tmp_path / "staging"
    staging.mkdir()
    monkeypatch.setenv("TMPDIR", str(staging))
    return staging


@pytest.fixture
def catalog(tmp_path, warehouse, monkeypatch):
    catalog = SqlCatalog("default", uri=f"sqlite:///{tmp_path}/catalog.db", warehouse=f"file://{warehouse}")
    catalog.create_namespace("test_db")
    monkeypatch.setattr("target_iceberg.sinks.load_catalog", lambda *args, **kwargs: catalog)
    return catalog


def sync(ids: list, schema: dict = SCHEMA, config: dict = CONFIG, before_last_record=None) -> None:
    """Send one record for each id. before_last_record runs when all batches but the last are written."""
    def lines():
        yield json.dumps({"type": "SCHEMA", "stream": "users", "schema": schema, "key_properties": []}) + "\n"
        for position, i in enumerate(ids):
            if before_last_record and position == len(ids) - 1:
                before_last_record()
            yield json.dumps({"type": "RECORD", "stream": "users", "record": {"id": i}}) + "\n"
    TargetIceberg(config=config).listen(file_input=lines())


def table_ids(catalog) -> list:
    return sorted(catalog.load_table("test_db.users").scan().to_arrow()["id"].to_pylist())


def data_files(warehouse: Path) -> set[Path]:
    return set(warehouse.rglob("*.parquet"))


def rows(ids: list[str]) -> pa.Table:
    return pa.table({"id": ids, "name": [None] * len(ids)}, schema=pa.schema([("id", pa.string()), ("name", pa.string())]))


def fail(*args, **kwargs):
    raise ConnectionError("metastore is gone")


def test_batches_are_staged_locally_and_reach_the_table_only_at_the_end_of_the_stream(catalog, warehouse, staging):
    sync(["old"])
    files_before = data_files(warehouse)
    seen_while_running = {}

    def observe():
        seen_while_running["staged_bytes"] = sum(file.stat().st_size for file in staging.rglob("*.arrow")) > 0
        seen_while_running["new_data_files"] = len(data_files(warehouse) - files_before)
        seen_while_running["ids"] = table_ids(catalog)

    sync(["a", "b", "c", "d", "e"], before_last_record=observe)

    assert seen_while_running == {"staged_bytes": True, "new_data_files": 0, "ids": ["old"]}
    assert table_ids(catalog) == ["a", "b", "c", "d", "e"]
    assert list(staging.iterdir()) == []


def test_stream_failing_after_some_batches_keeps_the_table(catalog):
    sync(["old"])
    with pytest.raises(InvalidRecord):
        sync(["a", "b", "c", "d", {"not": "a string"}], schema=SCHEMA | {"additionalProperties": False})
    assert table_ids(catalog) == ["old"]


def test_changed_schema_replaces_schema_and_rows_together(catalog):
    sync(["old"])
    seen_while_running = {}

    def observe():
        table = catalog.load_table("test_db.users")
        seen_while_running["columns"] = table.schema().column_names
        seen_while_running["ids"] = table_ids(catalog)

    sync([1, 2, 3, 4, 5], schema=CHANGED_SCHEMA, before_last_record=observe)

    assert seen_while_running == {"columns": ["id", "name"], "ids": ["old"]}
    result = catalog.load_table("test_db.users").scan().to_arrow()
    assert sorted(result["id"].to_pylist()) == [1, 2, 3, 4, 5]
    assert {field.name: field.type for field in result.schema} == {
        "id": pa.int64(), "name": pa.string(), "active": pa.bool_()}


@pytest.mark.parametrize("ids, schema", [(["a", "b", "c"], SCHEMA), ([1, 2, 3], CHANGED_SCHEMA)])
def test_failing_commit_keeps_schema_and_rows_and_removes_the_staged_batches(catalog, staging, monkeypatch, ids, schema):
    sync(["old"])
    monkeypatch.setattr(catalog, "commit_table", fail)
    with pytest.raises(ConnectionError):
        sync(ids, schema=schema)
    monkeypatch.undo()
    table = catalog.load_table("test_db.users")
    assert table.schema().column_names == ["id", "name"]
    assert table.scan().to_arrow()["id"].to_pylist() == ["old"]
    assert list(staging.iterdir()) == []


def test_unusable_staging_directory_fails_instead_of_staging_elsewhere(catalog, staging, monkeypatch):
    sync(["old"])
    monkeypatch.setenv("TMPDIR", str(staging / "missing"))
    with pytest.raises(FileNotFoundError):
        sync(["a", "b", "c"])
    assert table_ids(catalog) == ["old"]


def test_staged_file_cut_off_between_batches_is_not_committed(catalog, staging, monkeypatch):
    sync(["old"])
    size_after_two_batches = {}
    open_file = pa.OSFile

    def cut_off_and_open(path, *args, **kwargs):
        with open(path, "r+b") as staged_file:
            staged_file.truncate(size_after_two_batches["bytes"])
        return open_file(path, *args, **kwargs)

    def remember_size():
        size_after_two_batches["bytes"] = next(staging.rglob("*.arrow")).stat().st_size

    monkeypatch.setattr(pa, "OSFile", cut_off_and_open)
    with pytest.raises(RuntimeError, match="Expected 5 rows for test_db.users, but wrote 4"):
        sync(["a", "b", "c", "d", "e"], before_last_record=remember_size)
    assert table_ids(catalog) == ["old"]


def test_passed_deadline_stops_the_writing_of_data_files_and_commits_nothing(catalog, warehouse, monkeypatch):
    sync(["old"])
    files_before = data_files(warehouse)
    write_data_files = sinks._dataframe_to_data_files

    def write_and_pass_the_deadline(**kwargs):
        written = list(write_data_files(**kwargs))
        monkeypatch.setattr(sinks.time, "monotonic", lambda: float("inf"))
        return written

    monkeypatch.setattr(sinks, "_dataframe_to_data_files", write_and_pass_the_deadline)
    with pytest.raises(RuntimeError, match="were not committed within"):
        sync(["a", "b", "c", "d", "e"])
    monkeypatch.undo()
    # Three batches were staged. Only the first was written before the deadline passed.
    assert len(data_files(warehouse) - files_before) == 1
    assert table_ids(catalog) == ["old"]


@pytest.mark.parametrize("records_before_the_change", [["a"], []])
def test_schema_changed_by_the_tap_during_the_run_fails_the_overwrite(catalog, records_before_the_change):
    config = CONFIG | {"allow_empty_for_streams": '["users"]'}
    sync(["old"], config=config)
    messages = [{"type": "SCHEMA", "stream": "users", "schema": SCHEMA, "key_properties": []}]
    messages += [{"type": "RECORD", "stream": "users", "record": {"id": i}} for i in records_before_the_change]
    messages += [{"type": "SCHEMA", "stream": "users", "schema": CHANGED_SCHEMA, "key_properties": []},
                 {"type": "RECORD", "stream": "users", "record": {"id": 1}}]
    with pytest.raises(RuntimeError, match="changed its schema or key properties during the run"):
        TargetIceberg(config=config).listen(file_input=io.StringIO("".join(json.dumps(m) + "\n" for m in messages)))
    assert table_ids(catalog) == ["old"]


def test_schema_repeated_by_the_tap_is_accepted(catalog):
    messages = [{"type": "SCHEMA", "stream": "users", "schema": SCHEMA, "key_properties": []},
                {"type": "RECORD", "stream": "users", "record": {"id": "a"}},
                {"type": "SCHEMA", "stream": "users", "schema": SCHEMA, "key_properties": []},
                {"type": "RECORD", "stream": "users", "record": {"id": "b"}}]
    TargetIceberg(config=CONFIG).listen(file_input=io.StringIO("".join(json.dumps(m) + "\n" for m in messages)))
    assert table_ids(catalog) == ["a", "b"]


def test_target_that_fails_while_reading_leaves_no_staged_batches(tmp_path, staging):
    """Run as a process of its own: the staged batches of a run that fails before clean_up go when it exits."""
    messages = [{"type": "SCHEMA", "stream": "users", "schema": SCHEMA | {"additionalProperties": False},
                 "key_properties": []}]
    messages += [{"type": "RECORD", "stream": "users", "record": {"id": i}} for i in ["a", "b", "c", "d"]]
    messages += [{"type": "RECORD", "stream": "users", "record": {"not": "in the schema"}}]
    (tmp_path / "config.json").write_text(json.dumps(CONFIG))
    script = (
        "import sys, pathlib, target_iceberg.sinks as sinks\n"
        "from pyiceberg.catalog.sql import SqlCatalog\n"
        "from target_iceberg.target import TargetIceberg\n"
        f"catalog = SqlCatalog('default', uri='sqlite:///{tmp_path}/catalog.db', warehouse='file://{tmp_path}/warehouse')\n"
        "catalog.create_namespace('test_db')\n"
        "sinks.load_catalog = lambda *args, **kwargs: catalog\n"
        "staging = pathlib.Path(sys.argv[1])\n"
        "try:\n"
        "    TargetIceberg(config=sys.argv[2]).listen()\n"
        "finally:\n"
        "    print('staged while failing:', len(list(staging.rglob('*.arrow'))), file=sys.stderr)\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", script, str(staging), str(tmp_path / "config.json")],
        input="".join(json.dumps(m) + "\n" for m in messages), capture_output=True, text=True,
        env={"TMPDIR": str(staging), "PATH": ""}, check=False)

    assert result.returncode != 0
    assert "staged while failing: 1" in result.stderr
    assert list(staging.iterdir()) == []


def test_schema_changed_by_another_writer_while_the_stream_runs_fails_the_overwrite(catalog):
    sync(["old"])

    def drop_and_add_name():
        with catalog.load_table("test_db.users").update_schema() as update:
            update.delete_column("name")
        with catalog.load_table("test_db.users").update_schema() as update:
            update.add_column("name", StringType())

    with pytest.raises(CommitFailedException, match="current schema id has changed"):
        sync(["a", "b", "c"], before_last_record=drop_and_add_name)
    assert table_ids(catalog) == ["old"]


def test_commit_by_another_writer_while_the_stream_runs_fails_the_overwrite(catalog):
    sync(["old"])
    with pytest.raises(CommitFailedException):
        sync(["a", "b", "c"], before_last_record=lambda: catalog.load_table("test_db.users").append(rows(["other"])))
    assert table_ids(catalog) == ["old", "other"]


def test_commit_by_another_writer_before_the_first_batch_is_written_fails_the_overwrite(catalog):
    sync(["old"])
    # A batch larger than the stream: all records are still in memory when the other writer commits.
    with pytest.raises(CommitFailedException):
        sync(["a", "b", "c"], config=CONFIG | {"max_batch_size": 1000},
             before_last_record=lambda: catalog.load_table("test_db.users").append(rows(["other"])))
    assert table_ids(catalog) == ["old", "other"]


def test_table_created_by_another_writer_while_the_stream_runs_is_kept(catalog):
    def create_table():
        catalog.create_table("test_db.users", schema=rows([]).schema).append(rows(["other"]))

    with pytest.raises(CommitFailedException, match="Table already exists"):
        sync(["a", "b", "c"], before_last_record=create_table)
    assert table_ids(catalog) == ["other"]


def test_data_files_deleted_before_the_commit_fail_the_overwrite(catalog, monkeypatch):
    sync(["old"])
    write_data_files = sinks._dataframe_to_data_files

    def write_and_lose_data_files(**kwargs):
        written = list(write_data_files(**kwargs))
        for data_file in written:
            Path(data_file.file_path.removeprefix("file://")).unlink()
        return written

    monkeypatch.setattr(sinks, "_dataframe_to_data_files", write_and_lose_data_files)
    with pytest.raises(RuntimeError, match="were deleted before they were committed"):
        sync(["a", "b", "c"])
    assert table_ids(catalog) == ["old"]


def test_missing_table_is_created(catalog):
    sync(["a", "b", "c"])
    assert table_ids(catalog) == ["a", "b", "c"]


def test_deduplication_drops_duplicates_across_batches(catalog):
    sync(["a", "b", "a", "c", "a"], config=CONFIG | {"deduplicate_data_for_streams": '["users"]'})
    assert table_ids(catalog) == ["a", "b", "c"]
