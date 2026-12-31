"""Iceberg target sink class, which handles writing streams."""

from __future__ import annotations

import os
import re
import tempfile
import time
from collections.abc import Iterator
from datetime import datetime
from functools import cached_property
from pathlib import Path

import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import AlwaysTrue
from pyiceberg.io import load_file_io
from pyiceberg.io.pyarrow import (_check_pyarrow_schema_compatible, _dataframe_to_data_files,
                                  _pyarrow_to_schema_without_ids)
from pyiceberg.table import CreateTableTransaction, Transaction
from pyiceberg.table.update import AssertCurrentSchemaId
from singer_sdk.helpers._flattening import flatten_record, flatten_schema
from singer_sdk.sinks import BatchSink
from singer_sdk.exceptions import ConfigValidationError

from target_iceberg.utils import (create_pyarrow_table, flatten_schema_to_pyarrow_schema, process_json_config,
                                  deduplicate_table, to_snake_case, schemas_match)

SYNCED_COLUMN_NAME = "synced_ms"
# Automatically add _ suffix to columns which can break scala code generated definitions
AUTOMATIC_COLUMN_RENAMES = {"public", "org", "private", "default", "schema", "uuid"}
# Orphan-file clean-up of an Iceberg table deletes data files that no snapshot refers to once they are older than
# its retention. The data files of an overwrite are in that state from their writing until the commit. This
# target assumes a deployment whose retention is an hour or longer, and commits within 45 minutes of writing the
# first file or not at all. A deployment with a shorter retention has to lower this.
OVERWRITE_COMMIT_DEADLINE_SECONDS = 45 * 60

class IcebergSink(BatchSink):
    def __init__(self, target, schema, stream_name, key_properties) -> None:
        super().__init__(
            target=target,
            schema=schema,
            stream_name=stream_name,
            key_properties=key_properties,
        )
        try:
            self.flatten_max_level = self.config.get("max_flatten_level", 0)
            self.skip_add_synced_field = self.config.get("skip_add_synced_field", False)
            self.start_time = datetime.utcnow()

            self.validate_config()
            # Only an overwrite that deduplicates holds its rows here: see stage_overwrite_batch.
            self.data_buffer = self.pyarrow_schema.empty_table()
            self.staging_directory: tempfile.TemporaryDirectory | None = None
            self.staging_writer: pa.RecordBatchStreamWriter | None = None
            self.staged_rows = 0
        except Exception as e:
            # add explicit logging, as for some reason meltano doesn't show the message in logs.
            self.logger.error(e)
            raise e

    def setup(self) -> None:
        """Called by the SDK when the sink is created, before the first record of the stream."""
        super().setup()
        if self.overwrite_data:
            # Opened here, not with the first batch: a commit that another writer makes while records are
            # still collected in memory has to fail this overwrite as well.
            self.overwrite_transaction

    def validate_config(self) -> None:
        # Check column renames
        missing_keys = set(self.column_renames.keys()) - set(self.flatten_schema.get("properties", {}).keys())
        if missing_keys:
            raise ConfigValidationError(f"Some columns marked from rename do not exist in schema: {missing_keys}")

        # Check primary key if upsert is set
        if self.upsert_data and not self.primary_key:
            raise ConfigValidationError("Upsert is set, but no primary key defined.")

        # We can't do deduplication for incremental writing as deduplication is done in memory and we don't have the
        # entire data set in memory to perform it.
        if self.deduplicate_data and not self.upsert_data and not self.overwrite_data:
            raise ConfigValidationError("Deduplication is only allowed when upsert or overwrite is enabled.")

        if self.allow_empty and not self.overwrite_data:
            raise ConfigValidationError("allow_empty_for_streams only applies to streams in overwrite_data_for_streams.")

    @cached_property
    def pyarrow_schema(self):
        return flatten_schema_to_pyarrow_schema(self.flatten_schema, self.column_renames)

    @cached_property
    def table_name(self) -> str:
        snake_case_stream_name = to_snake_case(self.stream_name)
        table_renames = process_json_config(self.config.get("table_renames", '{}'),
                                            config_name="table_renames",
                                            expected_type=dict)
        if self.stream_name in table_renames or '*' in table_renames:
            snake_case_stream_name = table_renames.get(self.stream_name, table_renames.get('*', snake_case_stream_name))

        table_name_prefix = f"{self.config.get('table_name_prefix')}_" if self.config.get("table_name_prefix") else ""
        table_name_suffix = f"_{self.config.get('table_name_suffix')}" if self.config.get("table_name_suffix") else ""
        if self.config.get('prod'):
            return f"{self.config['db_name']}.{table_name_prefix}{snake_case_stream_name}{table_name_suffix}"
        else:
            return f"scratch.{self.config['db_name']}__{table_name_prefix}{snake_case_stream_name}{table_name_suffix}"

    @cached_property
    def flatten_schema(self):
        result = flatten_schema(self.schema, max_level=self.flatten_max_level)
        if not self.skip_add_synced_field:
            result.get("properties", {}).update({SYNCED_COLUMN_NAME: {"type": "STRING", "format": "date-time"}})

        return result

    @cached_property
    def column_renames(self) -> dict[str, str]:

        result = {key: re.sub(r'[\s\.,]+', '_', key).lower()
                               for key in self.flatten_schema.get("properties", {}).keys()}
        result.update({key: f"{key}_" for key in self.flatten_schema.get("properties", {}).keys()
                       if key in AUTOMATIC_COLUMN_RENAMES})
        result.update(process_json_config(
            self.config.get("column_renames", "{}"), config_name="column_renames", expected_type=dict))
        return {key: value for key, value in result.items() if key != value}

    def is_flag_set_for_streams(self, config_name: str) -> bool:
        return bool([s for s in process_json_config(
            self.config.get(config_name) or '[]', config_name=config_name, expected_type=list)
                     if s.strip().lower() == self.stream_name.lower()])

    @cached_property
    def overwrite_data(self) -> bool:
        return self.is_flag_set_for_streams("overwrite_data_for_streams")

    @cached_property
    def upsert_data(self) -> bool:
        return self.is_flag_set_for_streams("upsert_data_for_streams")

    @cached_property
    def allow_empty(self) -> bool:
        return self.is_flag_set_for_streams("allow_empty_for_streams")

    @cached_property
    def deduplicate_data(self) -> bool:
        return self.is_flag_set_for_streams("deduplicate_data_for_streams")

    @cached_property
    def primary_key(self) -> list[str]:
        keys = process_json_config(self.config.get("primary_key_for_streams") or '{}',
                                                    config_name="primary_key_for_streams",
                                                    expected_type=dict)
        key = keys.get(self.stream_name, self.key_properties)

        if key == ["*"]:
            key = [k for k in self.pyarrow_schema.names if k != SYNCED_COLUMN_NAME]

        if not set(key).issubset(set(self.pyarrow_schema.names)):
            raise ConfigValidationError(
                f"Some columns of the primary key {key} do not exist in table schema: {self.pyarrow_schema.names}")

        return key

    @cached_property
    def deduplicate_on_primary_key(self) -> bool:
        """Check if deduplication should be done based on primary key during record processing.
        Only enabled when not using overwrite_data, as overwrite doesn't use keys."""
        return self.deduplicate_data and bool(self.primary_key) and not self.overwrite_data

    @cached_property
    def catalog(self):
        return load_catalog("default", **{"engine.hive.lock-enabled": "false"})

    @cached_property
    def table(self):
        if not self.catalog.table_exists(self.table_name):
            self.logger.info(f'Table {self.table_name} does not exist, so creating it')
            return self.catalog.create_table(self.table_name, schema=self.pyarrow_schema)
        return self.catalog.load_table(self.table_name)

    @cached_property
    def overwrite_transaction(self) -> Transaction:
        """The transaction an overwrite stream is committed in. It is opened when the sink is created, which
        is when the schema of the stream arrives, and committed by clean_up.

        It keeps the state the table had when it was opened. A commit made to the table while the stream ran,
        by another run or by a compaction, therefore fails this one instead of being overwritten by it, and
        a table that another run created meanwhile fails the creation here.

        A table whose schema differs from the stream's gets the new schema in the same transaction, so its
        schema and its rows change together, or not at all.
        """
        if not self.catalog.table_exists(self.table_name):
            self.logger.info(f'Table {self.table_name} does not exist, it is created at the end of the stream')
            return self.catalog.create_table_transaction(self.table_name, schema=self.pyarrow_schema)
        transaction = self.catalog.load_table(self.table_name).transaction()
        # A change of the schema alone does not move the snapshot, so it would not fail the commit. The data
        # files are written for the schema seen here: a column dropped and added again meanwhile has another id.
        transaction._stage((), (AssertCurrentSchemaId(current_schema_id=transaction.table_metadata.current_schema_id),))
        existing_schema = transaction.table_metadata.schema().as_arrow()
        if not schemas_match(existing_schema, self.pyarrow_schema):
            self.logger.warning(f"Schema mismatch detected and overwrite enabled. "
                                f"Table {self.table_name} gets the new schema at the end of the stream")
            self.replace_schema(transaction, existing_schema)
        return transaction

    def replace_schema(self, transaction: Transaction, existing_schema: pa.Schema) -> None:
        """Stage the change of the table schema to the stream's schema.

        A column whose type or nullability differs is dropped and added again, not altered: Iceberg allows
        few type changes, and none of the existing rows survive the overwrite.
        """
        unchanged = {field.name for field in existing_schema
                     if field.name in self.pyarrow_schema.names
                     and schemas_match(pa.schema([field]), pa.schema([self.pyarrow_schema.field(field.name)]))}
        with transaction.update_schema(allow_incompatible_changes=True) as update:
            for name in existing_schema.names:
                if name not in unchanged:
                    update.delete_column(name)
            for field in _pyarrow_to_schema_without_ids(self.pyarrow_schema).fields:
                if field.name not in unchanged:
                    update.add_column(field.name, field.field_type, required=field.required)

    @cached_property
    def overwrite_io(self):
        return load_file_io(self.catalog.properties, self.overwrite_transaction.table_metadata.location)

    def stage_overwrite_batch(self, data: pa.Table) -> None:
        """Keep a batch of an overwrite stream until clean_up writes it to the table.

        The batch goes to a local Arrow file, so that memory holds one batch and not the stream. Nothing is
        written to the table before the end of the stream: files written there earlier would be unreferenced
        for as long as the extraction runs, and orphan-file clean-up of the table deletes such files.
        """
        table_metadata = self.overwrite_transaction.table_metadata
        _check_pyarrow_schema_compatible(
            table_metadata.schema(), provided_schema=data.schema, format_version=table_metadata.format_version)
        self.staged_rows += len(data)
        if self.deduplicate_data:
            # Deduplication compares all rows of the stream, so they are held in memory until the end
            self.data_buffer = pa.concat_tables([self.data_buffer, data])
            return
        if self.staging_writer is None:
            # The directory is passed, not left to tempfile: tempfile goes on to other directories, /tmp among
            # them, when the one in TMPDIR cannot be used. A directory that was configured has to be the one used.
            self.staging_directory = tempfile.TemporaryDirectory(prefix="target-iceberg-", dir=os.environ.get("TMPDIR"))
            self.staging_writer = pa.ipc.new_stream(str(Path(self.staging_directory.name) / "batches.arrow"), data.schema)
        self.staging_writer.write_table(data)

    def staged_batches(self) -> Iterator[pa.Table]:
        """The staged rows, one batch in memory at a time."""
        if self.deduplicate_data:
            self.logger.info(f'Deduplicating data')
            yield deduplicate_table(self.data_buffer)
        elif self.staging_writer is not None:
            staging_writer, self.staging_writer = self.staging_writer, None
            staging_writer.close()
            # Opened as a plain file: given a path, pyarrow maps the file into memory, and the mapped pages
            # count as memory of the process, which then grows with the stream again.
            with pa.OSFile(str(Path(self.staging_directory.name) / "batches.arrow")) as staged_file, \
                    pa.ipc.open_stream(staged_file) as reader:
                for batch in reader:
                    yield pa.Table.from_batches([batch])

    def discard_staged_batches(self) -> None:
        """Remove the local file of staged batches, when the overwrite is committed or has failed."""
        # The directory is removed also when the writer cannot be closed, as on a full disk.
        try:
            if self.staging_writer is not None:
                staging_writer, self.staging_writer = self.staging_writer, None
                staging_writer.close()
        finally:
            if self.staging_directory is not None:
                staging_directory, self.staging_directory = self.staging_directory, None
                staging_directory.cleanup()

    def check_overwrite_deadline(self, deadline: float) -> None:
        if time.monotonic() > deadline:
            raise RuntimeError(
                f"The data files for {self.table_name} were not committed within "
                f"{OVERWRITE_COMMIT_DEADLINE_SECONDS} s of the start of their writing, the time in which they "
                f"are taken to be safe from orphan-file clean-up of the table. The table is unchanged.")

    def commit_overwrite(self) -> None:
        """Write the staged rows as data files of the table and replace its contents with them in one commit."""
        transaction = self.overwrite_transaction
        deadline = time.monotonic() + OVERWRITE_COMMIT_DEADLINE_SECONDS
        data_files = []
        for batch in self.staged_batches():
            # Checked for every batch, so that a write that cannot finish in time stops when that is known.
            self.check_overwrite_deadline(deadline)
            if len(batch) == 0:
                continue
            data_files.extend(_dataframe_to_data_files(
                table_metadata=transaction.table_metadata, df=batch, io=self.overwrite_io))
            self.check_overwrite_deadline(deadline)

        # The end of a staged file that was cut off between two batches reads as the end of the stream.
        written_rows = sum(data_file.record_count for data_file in data_files)
        if not self.deduplicate_data and written_rows != self.staged_rows:
            raise RuntimeError(f"Expected {self.staged_rows} rows for {self.table_name}, but wrote {written_rows}. "
                               f"The table is unchanged.")
        missing_files = [data_file.file_path for data_file in data_files
                         if not self.overwrite_io.new_input(data_file.file_path).exists()]
        if missing_files:
            raise RuntimeError(f"Data files written for {self.table_name} were deleted before they were "
                               f"committed: {missing_files}. The table is unchanged.")
        self.check_overwrite_deadline(deadline)

        if not isinstance(transaction, CreateTableTransaction):
            transaction.delete(AlwaysTrue())
        if data_files:
            with transaction.update_snapshot().fast_append() as append_files:
                for data_file in data_files:
                    append_files.append_data_file(data_file)
        self.check_overwrite_deadline(deadline)
        transaction.commit_transaction()

    @cached_property
    def max_size(self) -> int:
        """Get max batch size.

        Returns:
            Max number of records to batch before `is_full=True`
        """
        return self.config.get("max_batch_size", 10000)

    def process_record_with_key_deduplication(self, record: dict, context: dict) -> None:
        # If deduplication on primary key is enabled, check for duplicates and replace if found
        if self.deduplicate_on_primary_key:
            """Add record to context, replacing any existing record with the same primary key."""
            # Initialize the key-to-index map if it doesn't exist
            if "key_to_index" not in context:
                context["key_to_index"] = {}

            # Create a key tuple from the primary key columns
            key_tuple = tuple(record.get(k) for k in self.primary_key)

            # Check if this key already exists
            if key_tuple in context["key_to_index"]:
                # Replace the existing record
                existing_index = context["key_to_index"][key_tuple]
                context["records"][existing_index] = record
                self.logger.info(f"Found duplicated record based on key, replacing old entry with key: {key_tuple}")
            else:
                # Add new record and track its index
                context["key_to_index"][key_tuple] = len(context["records"]) if "records" in context else 0
                super().process_record(record, context)
        else:
            super().process_record(record, context)

    def process_record(self, record: dict, context: dict) -> None:
        try:
            record_flatten = (
                flatten_record(
                    record,
                    flattened_schema=self.flatten_schema,
                    max_level=self.flatten_max_level,
                )
            )
            for old_name, new_name in self.column_renames.items():
                record_flatten[new_name] = record_flatten.pop(old_name, None)
            if not self.skip_add_synced_field:
                record_flatten = record_flatten | { SYNCED_COLUMN_NAME: self.start_time }

            self.process_record_with_key_deduplication(record_flatten, context)
        except Exception:
            self.logger.exception(f"Failed to process record")
            raise

    def process_batch(self, context: dict) -> None:
        self.logger.info(f'Processing batch for {self.stream_name} - table {self.table_name} '
                         f'with {len(context["records"])} records.')
        new_data = create_pyarrow_table(context.get("records", []), self.pyarrow_schema)
        self.logger.info(f"Pyarrow table size: {new_data.nbytes} | ({len(new_data)} rows)")
        if self.overwrite_data:
            self.stage_overwrite_batch(new_data)
        else:
            if self.upsert_data:
                # Only use deduplicate_table if not using primary key-based deduplication
                if self.deduplicate_data and not self.deduplicate_on_primary_key:
                    self.logger.info(f'Deduplicating batch')
                    new_data = deduplicate_table(new_data)

                self.table.upsert(new_data, join_cols=self.primary_key)
            else:
                self.table.append(new_data)
        del context["records"]
        # Clean up key-to-index map if it exists
        if "key_to_index" in context:
            del context["key_to_index"]

    def clean_up(self) -> None:
        """Perform any clean up actions required at end of a stream."""
        if self.overwrite_data:
            try:
                if self.staged_rows == 0 and not self.allow_empty:
                    raise ValueError(
                        f"Stream {self.stream_name} sent no records, so overwriting would empty "
                        f"table {self.table_name}. The table is unchanged. If this stream can be "
                        f"empty at the source, add it to allow_empty_for_streams.")
                self.logger.info(f'Overwriting data in the table {self.table_name}')
                self.commit_overwrite()
            finally:
                self.discard_staged_batches()
        super().clean_up()
