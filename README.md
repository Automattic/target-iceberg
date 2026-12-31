# target-iceberg

`target-iceberg` is a Singer target for iceberg.

Build with the [Meltano Target SDK](https://sdk.meltano.com).

## Installation

Install locally:

```bash
pip install -e .
```

`constraints.txt` generation:

```bash
$ pip-compile --generate-hashes --output-file=constraints.txt
```
and replace hashed with tagged version in `constraints.txt`:
`target-iceberg @ git+https://github.com/Automattic/target-iceberg.git@v1.20.0 ; python_version >= "3.9" and python_version < "4"`

## Usage

You can easily run `target-iceberg` by itself or in a pipeline using [Meltano](https://meltano.com/).

### Executing the Target Directly

```bash
target-iceberg --version
target-iceberg --help
# Test using the "Smoke Test" tap:
tap-smoke-test | target-iceberg --config /path/to/target-iceberg-config.json
```

## Overwrite streams

A stream listed in `overwrite_data_for_streams` replaces the contents of its table on every run.

- **Memory.** Each batch is appended to an Arrow IPC file in a temporary directory under `TMPDIR`, so memory holds one batch and not the stream. The directory needs room for about the Arrow size of the stream. If `TMPDIR` is set and cannot be used, the run fails; it does not fall back to another directory.
- **Publication.** At the end of the stream the staged batches are written as data files and committed in one Iceberg transaction. Readers see the previous contents until that commit, and a run that fails before it leaves the table unchanged.
- **Concurrent changes.** The transaction is opened when the stream's schema arrives. A commit that another writer makes to the table after that, a change of its schema, or the creation of a table that did not exist, fails the overwrite.
- **Schema changes between runs.** A schema that differs from the table's is changed in the same commit as the rows. A column whose type or nullability differs is dropped and added again, and changed and new columns are placed after the unchanged ones.
- **Schema changes within a run.** A tap that sends a different schema or different key properties for the stream fails the run.
- **Deduplication.** A stream that is also in `deduplicate_data_for_streams` is still held in memory as a whole, because its rows are compared with each other.
- **Empty streams.** A stream that sends no records fails and leaves the table unchanged, unless it is in `allow_empty_for_streams`.

### Hive catalogs and schema changes

The Hive Metastore compares the old and the new column list position by position and rejects a change whose types at a position are incompatible (`hive.metastore.disallow.incompatible.col.type.changes`, `true` by default). On such a metastore:

| Schema change | Result |
|---|---|
| Column added at the end | committed |
| Last column removed | committed |
| Column removed before another of a different type | rejected |
| Column type changed | rejected |

A rejected change fails the run with an `InvalidOperationException` from the metastore and leaves the table unchanged. To load the new schema, either set the metastore option to `false`, or drop the table, after which the next run creates it with the new schema.

### Orphan-file clean-up

The data files of an overwrite are not referred to by any snapshot between their writing and the commit. The target commits within 45 minutes of writing the first of them, or not at all (`OVERWRITE_COMMIT_DEADLINE_SECONDS` in `target_iceberg/sinks.py`). This assumes that orphan-file clean-up of the table keeps unreferenced files for an hour or longer.

## Developer Resources

Follow these instructions to contribute to this project.

### Initialize your Development Environment

Prerequisites:

- Python 3.9+
- [uv](https://docs.astral.sh/uv/)

```bash
uv sync
```

### Create and Run Tests

Create tests within the `tests` subfolder and
  then run:

```bash
uv run pytest
```

You can also test the `target-iceberg` CLI interface directly using `uv run`:

```bash
uv run target-iceberg --help
```

### Testing with [Meltano](https://meltano.com/)

_**Note:** This target will work in any Singer environment and does not require Meltano.
Examples here are for convenience and to streamline end-to-end orchestration scenarios._

<!--
Developer TODO:
Your project comes with a custom `meltano.yml` project file already created. Open the `meltano.yml` and follow any "TODO" items listed in
the file.
-->

Next, install Meltano (if you haven't already) and any needed plugins:

```bash
# Install meltano
pipx install meltano
# Initialize meltano within this directory
cd target-iceberg
meltano install
```

Now you can test and orchestrate using Meltano:

```bash
# Test invocation:
meltano invoke target-iceberg --version

# OR run a test ELT pipeline with the Smoke Test sample tap:
meltano run tap-smoke-test target-iceberg
```

### SDK Dev Guide

See the [dev guide](https://sdk.meltano.com/en/latest/dev_guide.html) for more instructions on how to use the Meltano Singer SDK to
develop your own Singer taps and targets.
