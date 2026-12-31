"""Iceberg target class."""

from __future__ import annotations

import json
import sys
from singer_sdk import typing as th
from singer_sdk.target_base import Target
from decimal import Decimal

from target_iceberg.sinks import IcebergSink


class DecimalEncoder(json.JSONEncoder):
    """JSON encoder for Decimal used in state."""
    def default(self, obj):
        if isinstance(obj, Decimal):
            return float(obj)
        return super().default(obj)


class TargetIceberg(Target):
    """Sample target for iceberg."""

    name = "target-iceberg"

    config_jsonschema = th.PropertiesList(
        th.Property(
            "prod",
            th.BooleanType,
            description="True if production db should be used, otherwise scratch will be used.",
            default=False,
        ),
        th.Property(
            "db_name",
            th.StringType,
            title="Db name",
            description="Output Db name e.g. some_db. Table name is derived from stream name automatically.",
        ),
        th.Property(
            "table_name_prefix",
            th.StringType,
            title="Table name prefix",
            description="Additional table name prefix e.g. 'a4a' would result in a table name like 'my_db.a4a_users'.",
        ),
        th.Property(
            "table_name_suffix",
            th.StringType,
            title="Table name suffix",
            description="Additional table name suffix e.g. 'tumblr' "
                        "would result in a table name like 'my_db.users_tumblr'.",
        ),
        th.Property(
            "max_batch_size",
            th.IntegerType,
            description="Max records to write in one batch. "
            "It can control the memory usage of the target.",
            default=10000,
        ),
        th.Property(
            "max_flatten_level",
            th.IntegerType,
            description="Max level of nesting to flatten",
            default=0,
        ),
        th.Property(
            "skip_add_synced_field",
            th.BooleanType,
            description="Skip adding synced_ms column",
        ),
        th.Property(
            "column_renames",
            th.StringType,
            description='Map of column renames e.g. { "old table name": "new_table_name" }',
        ),
        th.Property(
            "table_renames",
            th.StringType,
            description='Map of table renames e.g. { "old table name": "new_table_name" }. '
                        'This is useful if you want to rename a stream if name is invalid.',
        ),
        th.Property(
            "overwrite_data_for_streams",
            th.StringType,
            description='List of stream names for which existing data should be overwritten. '
                        'e.g. [ "stream 1", "stream 2" ].'
                        'Otherwise new data will be appended.',
            default="",
        ),
        th.Property(
            "allow_empty_for_streams",
            th.StringType,
            description='List of overwritten stream names that may send no records, e.g. [ "stream 1" ]. '
                        'An empty run of one of these streams empties its table. '
                        'An empty run of any other overwritten stream fails and leaves the table unchanged.',
            default="",
        ),
        th.Property(
            "deduplicate_data_for_streams",
            th.StringType,
            description='List of stream names for which data should be deduplicated (using all columns). '
                        'e.g. [ "stream 1", "stream 2" ].'
                        'This can only be used together with upsert or data overwrite, not for incremental writing.',
            default="",
        ),
        th.Property(
            "upsert_data_for_streams",
            th.StringType,
            description="Json list of stream names for which upsert should be used. This requires a primary"
                        "key to be set either automatically via key_properties stream definition or explicitly via the"
                        "primary_key_for_streams parameter.",
            default="",
        ),
        th.Property(
            "primary_key_for_streams",
            th.StringType,
            description='Map with stream names and their list of primary keys e.g. '
                        '{ "stream1": ["column1","column2"], "stream2": "column1" }. Used only if stream is in upsert_data_for_streams.'
                        '* can be used instead of list of columns to deduplicate by all columns.',
            default="",
        ),
    ).to_dict()

    default_sink_class = IcebergSink


    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.logger.info("Initialized target with config: %s", self.config)


    def get_sink(self, stream_name, *, record=None, schema=None, key_properties=None):
        """Fail when a stream that is overwritten changes its schema or key properties during a run.

        The SDK starts a new sink for the new schema and keeps the first one, and at the end of the input it
        commits the two one after the other. The table would end up with the rows of the second sink only, or,
        when the first has no rows, be emptied or fail on the empty-stream check before the second commits.
        """
        existing_sink = super().get_sink(stream_name) if self.sink_exists(stream_name) else None
        sink = super().get_sink(stream_name, record=record, schema=schema, key_properties=key_properties)
        if existing_sink is not None and sink is not existing_sink and existing_sink.overwrite_data:
            raise RuntimeError(
                f"Stream {stream_name} changed its schema or key properties during the run. A stream in "
                f"overwrite_data_for_streams has to keep one schema for the whole run. "
                f"Table {existing_sink.table_name} is unchanged.")
        return sink

    def discard_staged_batches(self) -> None:
        for sink in [*self._sinks_active.values(), *self._sinks_to_clear]:
            sink.discard_staged_batches()

    def process_endofpipe(self) -> None:
        # A sink whose last batch fails does not reach its clean_up, so its staged batches are removed here.
        # When reading the input fails, they are removed as the process ends, by tempfile itself.
        try:
            super().process_endofpipe()
        finally:
            self.discard_staged_batches()

    def _write_state_message(self, state: dict) -> None:
        """Emit the stream's latest state."""
        state_json = json.dumps(state, cls=DecimalEncoder)
        self.logger.info("Emitting completed target state %s", state_json)
        sys.stdout.write(f"{state_json}\n")
        sys.stdout.flush()


if __name__ == "__main__":
    TargetIceberg.cli()
