# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
# pylint:disable=redefined-outer-name,eval-used
import re
import uuid
from datetime import datetime
from pathlib import Path
from typing import cast
from urllib.parse import urlparse

import pyarrow as pa
import pytest

from pyiceberg import __version__
from pyiceberg.avro.file import AvroFile
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import ValidationException
from pyiceberg.expressions import EqualTo
from pyiceberg.io.pyarrow import _dataframe_to_data_files, write_positional_deletes
from pyiceberg.manifest import (
    DataFile,
    DataFileContent,
    FileFormat,
    ManifestContent,
    ManifestEntry,
    ManifestEntryStatus,
    ManifestFile,
)
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table, Transaction
from pyiceberg.table.snapshots import (
    Operation,
    Snapshot,
    SnapshotSummaryCollector,
    Summary,
    ancestors_between,
    ancestors_between_ids,
    ancestors_of,
    is_ancestor_of,
    is_parent_ancestor_of,
    latest_ancestor_before_timestamp,
    update_snapshot_summaries,
)
from pyiceberg.table.update.snapshot import _OverwriteFiles
from pyiceberg.transforms import DayTransform, IdentityTransform
from pyiceberg.typedef import Record
from pyiceberg.types import (
    BooleanType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestampType,
)


@pytest.fixture
def snapshot() -> Snapshot:
    return Snapshot(
        snapshot_id=25,
        parent_snapshot_id=19,
        sequence_number=200,
        timestamp_ms=1602638573590,
        manifest_list="s3:/a/b/c.avro",
        summary=Summary(Operation.APPEND),
        schema_id=3,
    )


@pytest.fixture
def snapshot_with_properties() -> Snapshot:
    return Snapshot(
        snapshot_id=25,
        parent_snapshot_id=19,
        sequence_number=200,
        timestamp_ms=1602638573590,
        manifest_list="s3:/a/b/c.avro",
        summary=Summary(Operation.APPEND, foo="bar"),
        schema_id=3,
    )


def test_serialize_summary() -> None:
    assert Summary(Operation.APPEND).model_dump_json() == """{"operation":"append"}"""


def test_serialize_summary_with_properties() -> None:
    summary = Summary(Operation.APPEND, property="yes")
    assert summary.model_dump_json() == """{"operation":"append","property":"yes"}"""


def test_serialize_snapshot(snapshot: Snapshot) -> None:
    assert snapshot.model_dump_json() == (
        '{"snapshot-id":25,"parent-snapshot-id":19,"sequence-number":200,"timestamp-ms":1602638573590,'
        '"manifest-list":"s3:/a/b/c.avro","summary":{"operation":"append"},"schema-id":3}'
    )


def test_serialize_snapshot_without_sequence_number() -> None:
    snapshot = Snapshot(
        snapshot_id=25,
        parent_snapshot_id=19,
        sequence_number=None,
        timestamp_ms=1602638573590,
        manifest_list="s3:/a/b/c.avro",
        summary=Summary(Operation.APPEND),
        schema_id=3,
    )
    actual = snapshot.model_dump_json()
    expected = (
        '{"snapshot-id":25,"parent-snapshot-id":19,"timestamp-ms":1602638573590,'
        '"manifest-list":"s3:/a/b/c.avro","summary":{"operation":"append"},"schema-id":3}'
    )
    assert actual == expected


def test_serialize_snapshot_with_properties(snapshot_with_properties: Snapshot) -> None:
    assert snapshot_with_properties.model_dump_json() == (
        '{"snapshot-id":25,"parent-snapshot-id":19,"sequence-number":200,"timestamp-ms":1602638573590,'
        '"manifest-list":"s3:/a/b/c.avro","summary":{"operation":"append","foo":"bar"},"schema-id":3}'
    )


def test_deserialize_summary() -> None:
    summary = Summary.model_validate_json("""{"operation": "append"}""")
    assert summary.operation == Operation.APPEND


def test_deserialize_summary_with_properties() -> None:
    summary = Summary.model_validate_json("""{"operation": "append", "property": "yes"}""")
    assert summary.operation == Operation.APPEND
    assert summary.additional_properties == {"property": "yes"}


def test_deserialize_snapshot(snapshot: Snapshot) -> None:
    payload = (
        '{"snapshot-id": 25, "parent-snapshot-id": 19, "sequence-number": 200, "timestamp-ms": 1602638573590, '
        '"manifest-list": "s3:/a/b/c.avro", "summary": {"operation": "append"}, "schema-id": 3}'
    )
    actual = Snapshot.model_validate_json(payload)
    assert actual == snapshot


def test_deserialize_snapshot_without_operation(snapshot: Snapshot) -> None:
    payload = (
        '{"snapshot-id": 25, "parent-snapshot-id": 19, "sequence-number": 200, "timestamp-ms": 1602638573590, '
        '"manifest-list": "s3:/a/b/c.avro", "summary": {}, "schema-id": 3}'
    )
    with pytest.warns(UserWarning, match="Encountered invalid snapshot summary: operation is missing, defaulting to overwrite"):
        actual = Snapshot.model_validate_json(payload)
    assert actual.summary.operation == Operation.OVERWRITE


def test_deserialize_snapshot_with_properties(snapshot_with_properties: Snapshot) -> None:
    payload = (
        '{"snapshot-id":25,"parent-snapshot-id":19,"sequence-number":200,"timestamp-ms":1602638573590,'
        '"manifest-list":"s3:/a/b/c.avro","summary":{"operation":"append","foo":"bar"},"schema-id":3}'
    )
    snapshot = Snapshot.model_validate_json(payload)
    assert snapshot == snapshot_with_properties


def test_snapshot_repr(snapshot: Snapshot) -> None:
    assert repr(snapshot) == (
        "Snapshot(snapshot_id=25, parent_snapshot_id=19, sequence_number=200, timestamp_ms=1602638573590, "
        "manifest_list='s3:/a/b/c.avro', summary=Summary(Operation.APPEND), schema_id=3)"
    )
    assert snapshot == eval(repr(snapshot))


def test_snapshot_with_properties_repr(snapshot_with_properties: Snapshot) -> None:
    assert repr(snapshot_with_properties) == (
        "Snapshot(snapshot_id=25, parent_snapshot_id=19, sequence_number=200, timestamp_ms=1602638573590, "
        "manifest_list='s3:/a/b/c.avro', summary=Summary(Operation.APPEND, **{'foo': 'bar'}), schema_id=3)"
    )
    assert snapshot_with_properties == eval(repr(snapshot_with_properties))


@pytest.fixture
def snapshot_with_key_id() -> Snapshot:
    return Snapshot(
        snapshot_id=25,
        parent_snapshot_id=19,
        sequence_number=200,
        timestamp_ms=1602638573590,
        manifest_list="s3:/a/b/c.avro",
        summary=Summary(Operation.APPEND),
        schema_id=3,
        key_id="table-key-1",
    )


def test_serialize_snapshot_with_key_id(snapshot_with_key_id: Snapshot) -> None:
    assert snapshot_with_key_id.model_dump_json() == (
        '{"snapshot-id":25,"parent-snapshot-id":19,"sequence-number":200,"timestamp-ms":1602638573590,'
        '"manifest-list":"s3:/a/b/c.avro","summary":{"operation":"append"},"schema-id":3,"key-id":"table-key-1"}'
    )


def test_deserialize_snapshot_with_key_id(snapshot_with_key_id: Snapshot) -> None:
    payload = (
        '{"snapshot-id": 25, "parent-snapshot-id": 19, "sequence-number": 200, "timestamp-ms": 1602638573590, '
        '"manifest-list": "s3:/a/b/c.avro", "summary": {"operation": "append"}, "schema-id": 3, "key-id": "table-key-1"}'
    )
    assert Snapshot.model_validate_json(payload) == snapshot_with_key_id


def test_snapshot_without_key_id_omits_it(snapshot: Snapshot) -> None:
    assert snapshot.key_id is None
    assert "key-id" not in snapshot.model_dump_json()


def test_snapshot_with_key_id_repr(snapshot_with_key_id: Snapshot) -> None:
    assert repr(snapshot_with_key_id) == (
        "Snapshot(snapshot_id=25, parent_snapshot_id=19, sequence_number=200, timestamp_ms=1602638573590, "
        "manifest_list='s3:/a/b/c.avro', summary=Summary(Operation.APPEND), schema_id=3, key_id='table-key-1')"
    )
    assert snapshot_with_key_id == eval(repr(snapshot_with_key_id))


@pytest.fixture
def manifest_file() -> ManifestFile:
    return ManifestFile.from_args(
        content=ManifestContent.DATA,
        manifest_length=100,
        added_files_count=1,
        existing_files_count=2,
        deleted_files_count=3,
        added_rows_count=100,
        existing_rows_count=110,
        deleted_rows_count=120,
    )


@pytest.mark.integration
def test_snapshot_summary_collector(table_schema_simple: Schema) -> None:
    ssc = SnapshotSummaryCollector()

    assert ssc.build() == {}
    data_file = DataFile.from_args(content=DataFileContent.DATA, record_count=100, file_size_in_bytes=1234, partition=Record())
    ssc.add_file(data_file, schema=table_schema_simple)

    assert ssc.build() == {
        "added-data-files": "1",
        "added-files-size": "1234",
        "added-records": "100",
    }


@pytest.mark.integration
def test_snapshot_summary_collector_with_partition() -> None:
    # Given

    ssc = SnapshotSummaryCollector()

    assert ssc.build() == {}
    schema = Schema(
        NestedField(field_id=1, name="bool_field", field_type=BooleanType(), required=False),
        NestedField(field_id=2, name="string_field", field_type=StringType(), required=False),
        NestedField(field_id=3, name="int_field", field_type=IntegerType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=3, field_id=1001, transform=IdentityTransform(), name="int_field"))
    data_file_1 = DataFile.from_args(content=DataFileContent.DATA, record_count=100, file_size_in_bytes=1234, partition=Record(1))
    data_file_2 = DataFile.from_args(content=DataFileContent.DATA, record_count=200, file_size_in_bytes=4321, partition=Record(2))
    # When
    ssc.add_file(data_file=data_file_1, schema=schema, partition_spec=spec)
    ssc.remove_file(data_file=data_file_1, schema=schema, partition_spec=spec)
    ssc.remove_file(data_file=data_file_2, schema=schema, partition_spec=spec)

    # Then
    assert ssc.build() == {
        "added-files-size": "1234",
        "removed-files-size": "5555",
        "added-data-files": "1",
        "deleted-data-files": "2",
        "added-records": "100",
        "deleted-records": "300",
        "changed-partition-count": "2",
    }

    # When
    ssc.set_partition_summary_limit(10)

    # Then
    assert ssc.build() == {
        "added-files-size": "1234",
        "removed-files-size": "5555",
        "added-data-files": "1",
        "deleted-data-files": "2",
        "added-records": "100",
        "deleted-records": "300",
        "changed-partition-count": "2",
        "partition-summaries-included": "true",
        "partitions.int_field=1": (
            "added-files-size=1234,removed-files-size=1234,added-data-files=1,"
            "deleted-data-files=1,added-records=100,deleted-records=100"
        ),
        "partitions.int_field=2": "removed-files-size=4321,deleted-data-files=1,deleted-records=200",
    }


@pytest.mark.integration
def test_snapshot_summary_collector_with_partition_limit_in_constructor() -> None:
    # Given
    partition_summary_limit = 10
    ssc = SnapshotSummaryCollector(partition_summary_limit=partition_summary_limit)

    assert ssc.build() == {}
    schema = Schema(
        NestedField(field_id=1, name="bool_field", field_type=BooleanType(), required=False),
        NestedField(field_id=2, name="string_field", field_type=StringType(), required=False),
        NestedField(field_id=3, name="int_field", field_type=IntegerType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=3, field_id=1001, transform=IdentityTransform(), name="int_field"))
    data_file_1 = DataFile.from_args(content=DataFileContent.DATA, record_count=100, file_size_in_bytes=1234, partition=Record(1))
    data_file_2 = DataFile.from_args(content=DataFileContent.DATA, record_count=200, file_size_in_bytes=4321, partition=Record(2))

    # When
    ssc.add_file(data_file=data_file_1, schema=schema, partition_spec=spec)
    ssc.remove_file(data_file=data_file_1, schema=schema, partition_spec=spec)
    ssc.remove_file(data_file=data_file_2, schema=schema, partition_spec=spec)

    # Then
    assert ssc.build() == {
        "added-files-size": "1234",
        "removed-files-size": "5555",
        "added-data-files": "1",
        "deleted-data-files": "2",
        "added-records": "100",
        "deleted-records": "300",
        "changed-partition-count": "2",
        "partition-summaries-included": "true",
        "partitions.int_field=1": (
            "added-files-size=1234,removed-files-size=1234,added-data-files=1,"
            "deleted-data-files=1,added-records=100,deleted-records=100"
        ),
        "partitions.int_field=2": "removed-files-size=4321,deleted-data-files=1,deleted-records=200",
    }


@pytest.mark.integration
def test_partition_summaries_included_not_set_when_no_change() -> None:
    ssc = SnapshotSummaryCollector()
    # No files added, so no partition_metrics
    ssc.set_partition_summary_limit(10)
    result = ssc.build()
    assert "partition-summaries-included" not in result
    assert result == {}  # Should be empty dict


@pytest.mark.integration
def test_partition_summaries_included_not_set_when_unpartitioned_files(table_schema_simple: Schema) -> None:
    ssc = SnapshotSummaryCollector()
    data_file = DataFile.from_args(content=DataFileContent.DATA, record_count=100, file_size_in_bytes=1234, partition=Record())
    ssc.add_file(data_file, schema=table_schema_simple)
    ssc.set_partition_summary_limit(10)
    result = ssc.build()
    assert "partition-summaries-included" not in result


def test_merge_snapshot_summaries_empty() -> None:
    assert update_snapshot_summaries(Summary(Operation.APPEND)) == Summary(
        operation=Operation.APPEND,
        **{
            "total-data-files": "0",
            "total-delete-files": "0",
            "total-records": "0",
            "total-files-size": "0",
            "total-position-deletes": "0",
            "total-equality-deletes": "0",
        },
    )


def test_merge_snapshot_summaries_new_summary() -> None:
    actual = update_snapshot_summaries(
        summary=Summary(
            operation=Operation.APPEND,
            **{
                "added-data-files": "1",
                "added-delete-files": "2",
                "added-equality-deletes": "3",
                "added-files-size": "4",
                "added-position-deletes": "5",
                "added-records": "6",
            },
        )
    )

    expected = Summary(
        operation=Operation.APPEND,
        **{
            "added-data-files": "1",
            "added-delete-files": "2",
            "added-equality-deletes": "3",
            "added-files-size": "4",
            "added-position-deletes": "5",
            "added-records": "6",
            "total-data-files": "1",
            "total-delete-files": "2",
            "total-records": "6",
            "total-files-size": "4",
            "total-position-deletes": "5",
            "total-equality-deletes": "3",
        },
    )

    assert actual == expected


def test_merge_snapshot_summaries_overwrite_summary() -> None:
    actual = update_snapshot_summaries(
        summary=Summary(
            operation=Operation.OVERWRITE,
            **{
                "added-data-files": "1",
                "added-delete-files": "2",
                "added-equality-deletes": "3",
                "added-files-size": "4",
                "added-position-deletes": "5",
                "added-records": "6",
            },
        ),
        previous_summary={
            "total-data-files": "1",
            "total-delete-files": "1",
            "total-equality-deletes": "1",
            "total-files-size": "1",
            "total-position-deletes": "1",
            "total-records": "1",
        },
    )

    expected = {
        "added-data-files": "1",
        "added-delete-files": "2",
        "added-equality-deletes": "3",
        "added-files-size": "4",
        "added-position-deletes": "5",
        "added-records": "6",
        "total-data-files": "2",
        "total-delete-files": "3",
        "total-records": "7",
        "total-files-size": "5",
        "total-position-deletes": "6",
        "total-equality-deletes": "4",
    }

    assert actual.additional_properties == expected


def test_invalid_operation() -> None:
    with pytest.raises(ValueError) as e:
        update_snapshot_summaries(summary=Summary(Operation.REPLACE))
    assert "Operation not implemented: Operation.REPLACE" in str(e.value)


def test_invalid_type() -> None:
    with pytest.raises(ValueError) as e:
        update_snapshot_summaries(
            summary=Summary(
                operation=Operation.OVERWRITE,
                **{
                    "added-data-files": "1",
                    "added-delete-files": "2",
                    "added-equality-deletes": "3",
                    "added-files-size": "4",
                    "added-position-deletes": "5",
                    "added-records": "6",
                },
            ),
            previous_summary={"total-data-files": "abc"},  # should be a number
        )

    assert "Could not parse summary property total-data-files to an int: abc" in str(e.value)


def test_ancestors_of(table_v2: Table) -> None:
    assert list(ancestors_of(table_v2.current_snapshot(), table_v2.metadata)) == [
        Snapshot(
            snapshot_id=3055729675574597004,
            parent_snapshot_id=3051729675574597004,
            sequence_number=1,
            timestamp_ms=1555100955770,
            manifest_list="s3://a/b/2.avro",
            summary=Summary(Operation.APPEND),
            schema_id=1,
        ),
        Snapshot(
            snapshot_id=3051729675574597004,
            parent_snapshot_id=None,
            sequence_number=0,
            timestamp_ms=1515100955770,
            manifest_list="s3://a/b/1.avro",
            summary=Summary(Operation.APPEND),
            schema_id=None,
        ),
    ]


def test_ancestors_of_recursive_error(table_v2_with_extensive_snapshots: Table) -> None:
    # Test RecursionError: maximum recursion depth exceeded
    assert (
        len(
            list(
                ancestors_of(
                    table_v2_with_extensive_snapshots.current_snapshot(),
                    table_v2_with_extensive_snapshots.metadata,
                )
            )
        )
        == 2000
    )


def test_ancestors_between(table_v2_with_extensive_snapshots: Table) -> None:
    oldest_snapshot = table_v2_with_extensive_snapshots.snapshots()[0]
    current_snapshot = cast(Snapshot, table_v2_with_extensive_snapshots.current_snapshot())
    assert (
        len(
            list(
                ancestors_between(
                    oldest_snapshot,
                    current_snapshot,
                    table_v2_with_extensive_snapshots.metadata,
                )
            )
        )
        == 2000
    )


def test_is_ancestor_of(table_v2: Table) -> None:
    snapshot_id, ancestor_snapshot_id = 3055729675574597004, 3051729675574597004

    # The older snapshot is an ancestor of the newer one.
    assert is_ancestor_of(snapshot_id, ancestor_snapshot_id, table_v2.metadata)
    # A snapshot is its own ancestor.
    assert is_ancestor_of(snapshot_id, snapshot_id, table_v2.metadata)
    # A descendant is not an ancestor of its parent.
    assert not is_ancestor_of(ancestor_snapshot_id, snapshot_id, table_v2.metadata)
    # An ID not in the chain is not an ancestor.
    assert not is_ancestor_of(snapshot_id, 42, table_v2.metadata)
    # Raises when the start snapshot ID is missing from metadata.
    with pytest.raises(ValueError, match="Cannot find snapshot: 42"):
        is_ancestor_of(42, snapshot_id, table_v2.metadata)


def test_is_parent_ancestor_of(table_v2: Table) -> None:
    snapshot_id, ancestor_snapshot_id = 3055729675574597004, 3051729675574597004

    # The older snapshot is the parent of an ancestor (here, of `snapshot_id` itself).
    assert is_parent_ancestor_of(snapshot_id, ancestor_snapshot_id, table_v2.metadata)
    # A snapshot is not its own parent ancestor.
    assert not is_parent_ancestor_of(snapshot_id, snapshot_id, table_v2.metadata)
    # A descendant is not a parent ancestor of its parent.
    assert not is_parent_ancestor_of(ancestor_snapshot_id, snapshot_id, table_v2.metadata)
    # An ID not referenced anywhere in the chain is not a parent ancestor.
    assert not is_parent_ancestor_of(snapshot_id, 42, table_v2.metadata)
    # Raises when the start snapshot ID is missing from metadata.
    with pytest.raises(ValueError, match="Cannot find snapshot: 42"):
        is_parent_ancestor_of(42, snapshot_id, table_v2.metadata)


def test_ancestors_between_ids(table_v2: Table) -> None:
    snapshot_id, ancestor_snapshot_id = 3055729675574597004, 3051729675574597004

    # Exclusive-inclusive: just `snapshot_id`.
    assert [s.snapshot_id for s in ancestors_between_ids(ancestor_snapshot_id, snapshot_id, table_v2.metadata)] == [snapshot_id]
    # Equal from/to is empty.
    assert list(ancestors_between_ids(snapshot_id, snapshot_id, table_v2.metadata)) == []


def test_ancestors_between_ids_missing_from_snapshot(table_v2: Table) -> None:
    snapshot_id, ancestor_snapshot_id = 3055729675574597004, 3051729675574597004

    # With from=None, all ancestors are returned.
    assert [
        s.snapshot_id
        for s in ancestors_between_ids(
            from_snapshot_id_exclusive=None, to_snapshot_id_inclusive=snapshot_id, table_metadata=table_v2.metadata
        )
    ] == [snapshot_id, ancestor_snapshot_id]


def test_latest_ancestor_before_timestamp() -> None:
    from pyiceberg.table.metadata import TableMetadataV2

    # Create metadata with 4 snapshots at ordered timestamps
    metadata = TableMetadataV2.model_validate(
        {
            "format-version": 2,
            "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
            "location": "s3://bucket/test/location",
            "last-sequence-number": 4,
            "last-updated-ms": 1602638573590,
            "last-column-id": 1,
            "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "x", "required": True, "type": "long"}]}],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "current-snapshot-id": 4,
            "snapshots": [
                {
                    "snapshot-id": 1,
                    "timestamp-ms": 1000,
                    "sequence-number": 1,
                    "summary": {"operation": "append"},
                    "manifest-list": "s3://a/1.avro",
                },
                {
                    "snapshot-id": 2,
                    "parent-snapshot-id": 1,
                    "timestamp-ms": 2000,
                    "sequence-number": 2,
                    "summary": {"operation": "append"},
                    "manifest-list": "s3://a/2.avro",
                },
                {
                    "snapshot-id": 3,
                    "parent-snapshot-id": 2,
                    "timestamp-ms": 3000,
                    "sequence-number": 3,
                    "summary": {"operation": "append"},
                    "manifest-list": "s3://a/3.avro",
                },
                {
                    "snapshot-id": 4,
                    "parent-snapshot-id": 3,
                    "timestamp-ms": 4000,
                    "sequence-number": 4,
                    "summary": {"operation": "append"},
                    "manifest-list": "s3://a/4.avro",
                },
            ],
        }
    )

    result = latest_ancestor_before_timestamp(metadata, 3500)
    assert result is not None
    assert result.snapshot_id == 3

    result = latest_ancestor_before_timestamp(metadata, 2500)
    assert result is not None
    assert result.snapshot_id == 2

    result = latest_ancestor_before_timestamp(metadata, 5000)
    assert result is not None
    assert result.snapshot_id == 4

    result = latest_ancestor_before_timestamp(metadata, 3000)
    assert result is not None
    assert result.snapshot_id == 2

    result = latest_ancestor_before_timestamp(metadata, 1000)
    assert result is None


def test_snapshot_producer_bounded_metadata_access(table_v2: Table) -> None:
    """Transaction.table_metadata replays staged updates via update_table_metadata on
    every access, so the snapshot producer must not read it once per item. Guards the
    hoisting introduced in #2674 and extended here.
    """
    from unittest import mock

    from pyiceberg.table.update import update_table_metadata
    from pyiceberg.table.update.snapshot import _FastAppendFiles, _MergeAppendFiles

    def make_file() -> DataFile:
        return DataFile.from_args(content=DataFileContent.DATA, record_count=1, file_size_in_bytes=1, partition=Record())

    txn = table_v2.transaction()

    with mock.patch("pyiceberg.table.update_table_metadata", wraps=update_table_metadata) as spy:
        # _summary() cost must not scale with the number of data files
        def summary_calls(n_files: int) -> int:
            append = _FastAppendFiles(operation=Operation.APPEND, transaction=txn, io=table_v2.io)
            for _ in range(n_files):
                append.append_data_file(make_file())
            spy.reset_mock()
            append._summary()
            return spy.call_count

        few, many = summary_calls(10), summary_calls(100)
        assert few == many, f"_summary() update_table_metadata calls scale with file count ({few} vs {many})"
        assert many <= 2, f"_summary() triggered {many} update_table_metadata calls; expected O(1)"

        # _MergeAppendFiles.__init__ should add exactly one call over _FastAppendFiles.__init__
        spy.reset_mock()
        _FastAppendFiles(operation=Operation.APPEND, transaction=txn, io=table_v2.io)
        fast_init = spy.call_count
        spy.reset_mock()
        _MergeAppendFiles(operation=Operation.APPEND, transaction=txn, io=table_v2.io)
        merge_init = spy.call_count
        assert merge_init - fast_init == 1, (
            f"_MergeAppendFiles.__init__ made {merge_init - fast_init} extra update_table_metadata "
            "calls over its superclass; expected 1 (hoisted)"
        )


@pytest.fixture
def overwrite_table(catalog: Catalog, arrow_table_simple: pa.Table) -> Table:
    catalog.create_namespace("default")
    table = catalog.create_table("default.overwrite", arrow_table_simple.schema)
    table.append(arrow_table_simple)
    return table


def test_snapshot_writes_include_engine_metadata(
    enable_environment_context: None, catalog: Catalog, arrow_table_simple: pa.Table
) -> None:
    catalog.create_namespace("default")
    table = catalog.create_table("default.engine_metadata", arrow_table_simple.schema)
    table.append(arrow_table_simple)
    table.overwrite(arrow_table_simple)
    table.delete()

    table.refresh()
    snapshots = table.snapshots()
    assert snapshots
    for snapshot in snapshots:
        assert snapshot.summary is not None
        assert snapshot.summary["engine-name"] == "pyiceberg"
        assert snapshot.summary["engine-version"] == __version__


def test_snapshot_engine_metadata_overrides_snapshot_properties(
    enable_environment_context: None, catalog: Catalog, arrow_table_simple: pa.Table
) -> None:
    catalog.create_namespace("default")
    table = catalog.create_table("default.engine_metadata", arrow_table_simple.schema)
    table.append(
        arrow_table_simple,
        snapshot_properties={
            "engine-name": "custom-engine",
            "engine-version": "custom-version",
            "job-id": "snapshot-job",
        },
    )

    table.refresh()
    snapshot = table.current_snapshot()
    assert snapshot is not None
    assert snapshot.summary is not None
    assert snapshot.summary["engine-name"] == "pyiceberg"
    assert snapshot.summary["engine-version"] == __version__
    assert snapshot.summary["job-id"] == "snapshot-job"


def _write_data_file(table: Table, rows: pa.Table) -> DataFile:
    return next(
        iter(
            _dataframe_to_data_files(
                table_metadata=table.metadata,
                df=rows,
                io=table.io,
                write_uuid=uuid.uuid4(),
            )
        )
    )


def _total_data_file_count(table: Table) -> int:
    snapshot = table.current_snapshot()
    assert snapshot is not None and snapshot.summary is not None
    return int(snapshot.summary.additional_properties["total-data-files"])


def test_overwrite_replaces_existing_file(overwrite_table: Table, arrow_table_simple: pa.Table) -> None:
    original_file = next(iter(overwrite_table.scan().plan_files())).file
    replacement = _write_data_file(overwrite_table, arrow_table_simple.slice(0, 1))

    with overwrite_table.transaction() as tx:
        with tx.update_snapshot().overwrite() as overwrite:
            overwrite.delete_data_file(original_file)
            overwrite.append_data_file(replacement)

    assert overwrite_table.scan().to_arrow()["foo"].to_pylist() == ["a"]
    assert _total_data_file_count(overwrite_table) == 1


def test_overwrite_rejects_explicit_delete_missing_from_base_snapshot(catalog: Catalog, overwrite_table: Table) -> None:
    stale_file = next(iter(overwrite_table.scan().plan_files())).file
    stale_rows = overwrite_table.scan().to_arrow()

    # Delete the file before the replacement transaction begins
    with catalog.load_table(overwrite_table.name()).transaction() as tx:
        with tx.update_snapshot().overwrite() as overwrite:
            overwrite.delete_data_file(stale_file)

    current = catalog.load_table(overwrite_table.name())
    replacement = _write_data_file(current, stale_rows)
    expected_error = re.escape(f"Missing required files to delete: {stale_file.file_path}")

    with pytest.raises(ValidationException, match=expected_error):
        with current.transaction() as tx:
            with tx.update_snapshot().overwrite() as overwrite:
                overwrite.delete_data_file(stale_file)
                overwrite.append_data_file(replacement)

    metadata_path = Path(urlparse(current.location()).path) / "metadata"
    assert not any(metadata_path.glob(f"{overwrite.commit_uuid}-m*.avro"))

    committed = catalog.load_table(overwrite_table.name())
    assert committed.scan().to_arrow()["foo"].to_pylist() == []
    assert _total_data_file_count(committed) == 0


def test_overwrite_rejects_explicit_delete_without_parent_snapshot(
    catalog: Catalog, overwrite_table: Table, arrow_table_simple: pa.Table
) -> None:
    stale_file = next(iter(overwrite_table.scan().plan_files())).file
    empty = catalog.create_table("default.empty", arrow_table_simple.schema)
    expected_error = re.escape(f"Missing required files to delete: {stale_file.file_path}")

    with pytest.raises(ValidationException, match=expected_error):
        with empty.transaction() as tx:
            with tx.update_snapshot().overwrite() as overwrite:
                overwrite.delete_data_file(stale_file)


@pytest.fixture
def evolved_table(catalog: Catalog) -> Table:
    """A table whose partition spec has evolved, so two specs are in play.

    Files written before the evolution belong to spec 0; the table default is
    now spec 1. That is the ordinary state of any table using partition
    evolution, and the state a compaction has to write into.
    """
    catalog.create_namespace("evolved")
    schema = Schema(
        NestedField(1, "ts", TimestampType(), required=False),
        NestedField(2, "region", StringType(), required=False),
    )
    spec = PartitionSpec(PartitionField(source_id=1, field_id=1000, transform=DayTransform(), name="ts_day"))
    table = catalog.create_table("evolved.tbl", schema, partition_spec=spec)
    table.append(
        pa.table(
            {
                "ts": pa.array([datetime(2026, 1, 3, 1)], type=pa.timestamp("us")),
                "region": pa.array(["eu"]),
            }
        )
    )
    table.update_spec().add_identity("region").commit()
    return catalog.load_table("evolved.tbl")


def test_added_file_is_written_under_its_own_partition_spec(catalog: Catalog, evolved_table: Table) -> None:
    """An added file carrying a `spec_id` must land in a manifest for that spec.

    `_write_delete_manifest` already groups deleted entries by
    `data_file.spec_id`. `_write_added_manifest` declares one manifest under
    `table_metadata.spec()` — the table default — for every added file, whatever
    spec its partition values were computed under.

    That matters because a partition `Record` has the arity of the spec that
    produced it. Writing a spec-0 file (one partition field) into a manifest
    declared under spec 1 (two fields) does not merely mislabel it: the Avro
    writer indexes past the end of the record and raises
    `IndexError: list index out of range`, from inside
    `pyiceberg/avro/writer.py`, with nothing naming partition specs.

    A caller has exactly one channel for saying which spec an added file belongs
    to — `spec_id` is not part of the data-file struct, so it is absent on a
    freshly written file and set explicitly — and that channel is honoured on the
    delete side and ignored on the add side.
    """
    original = evolved_table.metadata
    rows = evolved_table.scan().to_arrow()

    # Written under spec 0, which is what a compaction produces for data it is
    # rewriting but not evolving.
    replacement = list(
        _dataframe_to_data_files(
            table_metadata=original.model_copy(update={"default_spec_id": 0}),
            df=rows,
            io=evolved_table.io,
            write_uuid=uuid.uuid4(),
        )
    )
    for data_file in replacement:
        data_file.spec_id = 0

    doomed = [task.file for task in evolved_table.scan().plan_files()]
    with evolved_table.transaction() as tx:
        with tx.update_snapshot().overwrite() as overwrite:
            for data_file in doomed:
                overwrite.delete_data_file(data_file)
            for data_file in replacement:
                overwrite.append_data_file(data_file)

    committed = catalog.load_table("evolved.tbl")
    snapshot = committed.current_snapshot()
    assert snapshot is not None

    for manifest in snapshot.manifests(io=committed.io):
        entries = manifest.fetch_manifest_entry(io=committed.io, discard_deleted=False)
        mismatched = {e.data_file.spec_id for e in entries} - {manifest.partition_spec_id}
        assert not mismatched, (
            f"manifest declares spec {manifest.partition_spec_id} but holds entries for "
            f"spec(s) {sorted(mismatched)}; partition values are then read through the "
            "wrong spec"
        )

    assert committed.scan().to_arrow().num_rows == rows.num_rows


def test_file_rewrite_survives_an_unrelated_concurrent_append(
    catalog: Catalog, overwrite_table: Table, arrow_table_simple: pa.Table
) -> None:
    """A rewrite asserts nothing about rows it never read, so an append cannot invalidate it.

    Serializable isolation ran `_validate_added_data_files` with a `None` filter
    for any operation without a conflict-detection filter, and a `None` filter
    matches everything -- so a file-level rewrite conflicted with *every*
    concurrent append, including one in a partition it never touched. Java draws
    the line differently and this test pins the corrected behaviour: RewriteFiles
    validates that its own files still exist, not that nobody else appended.

    `_validate_data_files_exist` is deliberately untouched by the change, which
    the companion test below holds it to.
    """
    original_file = next(iter(overwrite_table.scan().plan_files())).file
    replacement = _write_data_file(overwrite_table, arrow_table_simple.slice(0, 1))

    # The rewrite begins here: this transaction's base snapshot is captured now.
    tx = overwrite_table.transaction()
    update = tx.update_snapshot().overwrite()
    update.delete_data_file(original_file)
    update.append_data_file(replacement)

    # Someone else appends while it is in flight, touching none of its files.
    catalog.load_table(overwrite_table.name()).append(arrow_table_simple)

    update.commit()
    tx.commit_transaction()

    rewritten = catalog.load_table(overwrite_table.name())
    # The append survived and the rewrite landed: one replacement file plus the
    # three rows the concurrent append added.
    assert sorted(rewritten.scan().to_arrow()["foo"].to_pylist()) == ["a", "a", "b", "c"]


def test_file_rewrite_is_still_refused_when_its_own_files_were_replaced(
    catalog: Catalog, overwrite_table: Table, arrow_table_simple: pa.Table
) -> None:
    """The protection that matters must survive the loosening above.

    Narrowing added-file validation must not narrow this: if a concurrent commit
    replaced a file the rewrite is deleting, committing anyway would resurrect
    the rows it read at plan time and lose the other writer's update.
    """
    original_file = next(iter(overwrite_table.scan().plan_files())).file
    replacement = _write_data_file(overwrite_table, arrow_table_simple.slice(0, 1))

    tx = overwrite_table.transaction()
    update = tx.update_snapshot().overwrite()
    update.delete_data_file(original_file)
    update.append_data_file(replacement)

    # Someone else replaces the very file this rewrite is removing.
    other = catalog.load_table(overwrite_table.name())
    other_replacement = _write_data_file(other, arrow_table_simple.slice(1, 1))
    with other.transaction() as other_tx:
        with other_tx.update_snapshot().overwrite() as other_update:
            other_update.delete_data_file(original_file)
            other_update.append_data_file(other_replacement)

    # Matched on the file rather than the wording: which validator reports it
    # first varies (`Missing required files to delete` from
    # `_validate_data_files_exist`, `Data files were concurrently deleted` from
    # `_validate_no_new_deletes_for_data_files`), and the property under test is
    # that the rewrite is refused and told which file, not which check said so.
    with pytest.raises(ValidationException, match=re.escape(original_file.file_path)):
        update.commit()
        tx.commit_transaction()


@pytest.fixture
def deletable_table(catalog: Catalog) -> Table:
    """Five rows in one data file, so positions 0-4 are known and stable."""
    catalog.create_namespace("merge_on_read")
    rows = pa.table({"id": pa.array([1, 2, 3, 4, 5], type=pa.int64())})
    table = catalog.create_table("merge_on_read.t", rows.schema, properties={"format-version": "2"})
    table.append(rows)
    return table


def test_a_committed_positional_delete_file_removes_its_rows(deletable_table: Table) -> None:
    """The end-to-end claim: a merge-on-read table can be written and read back.

    Each piece passes on its own without this working -- a delete file can be well-formed, and a
    manifest correctly labelled, while the rows still come back. This is the test that says the
    three fit together.
    """
    data_file = next(iter(deletable_table.scan().plan_files())).file
    delete_file = write_positional_deletes(
        deletable_table.io, deletable_table.metadata, [(data_file.file_path, 1), (data_file.file_path, 3)]
    )

    with deletable_table.transaction() as txn:
        with txn.update_snapshot().overwrite() as producer:
            producer.append_data_file(delete_file)

    assert [row["id"] for row in deletable_table.scan().to_arrow().to_pylist()] == [1, 3, 5]


def test_a_delete_file_is_committed_into_its_own_manifest(deletable_table: Table) -> None:
    """Data files and delete files never share a manifest.

    The spec keeps them apart, and the failure if they do not is silent: a manifest labelled
    ``data`` that holds delete files is readable-but-wrong, because an engine that prunes on
    manifest content applies no deletes and reports no error.
    """
    data_file = next(iter(deletable_table.scan().plan_files())).file
    delete_file = write_positional_deletes(deletable_table.io, deletable_table.metadata, [(data_file.file_path, 0)])

    with deletable_table.transaction() as txn:
        with txn.update_snapshot().overwrite() as producer:
            producer.append_data_file(delete_file)

    snapshot = deletable_table.current_snapshot()
    assert snapshot is not None
    contents = sorted(ManifestContent(m.content).name for m in snapshot.manifests(deletable_table.io))
    assert contents == ["DATA", "DELETES"]
    for manifest in snapshot.manifests(deletable_table.io):
        entries = manifest.fetch_manifest_entry(deletable_table.io)
        expected = DataFileContent.DATA if manifest.content == ManifestContent.DATA else DataFileContent.POSITION_DELETES
        assert all(entry.data_file.content == expected for entry in entries), (
            "a manifest's declared content disagrees with the files inside it"
        )


def test_committing_a_delete_file_is_counted_in_the_snapshot_summary(deletable_table: Table) -> None:
    """The summary is what a maintenance runner reads to decide a table needs compacting.

    A merge-on-read table whose deletes are invisible in its own summary looks like one that needs
    nothing done to it.
    """
    data_file = next(iter(deletable_table.scan().plan_files())).file
    delete_file = write_positional_deletes(
        deletable_table.io, deletable_table.metadata, [(data_file.file_path, 1), (data_file.file_path, 3)]
    )

    with deletable_table.transaction() as txn:
        with txn.update_snapshot().overwrite() as producer:
            producer.append_data_file(delete_file)

    snapshot = deletable_table.current_snapshot()
    assert snapshot is not None
    summary = snapshot.summary
    assert summary is not None
    assert summary["added-position-deletes"] == "2"
    assert summary["added-delete-files"] == "1"
    assert summary["total-position-deletes"] == "2"


def test_an_upsert_commits_data_and_delete_files_into_separate_manifests(deletable_table: Table) -> None:
    """A row delta adds a replacement data file and a delete file in one snapshot.

    Grouping the added files by spec alone puts the replacement into the delete manifest, where an
    engine reading data files from data manifests never finds it.
    """
    data_file = next(iter(deletable_table.scan().plan_files())).file
    delete_file = write_positional_deletes(deletable_table.io, deletable_table.metadata, [(data_file.file_path, 1)])
    replacement = list(
        _dataframe_to_data_files(
            table_metadata=deletable_table.metadata,
            df=pa.table({"id": pa.array([20], type=pa.int64())}),
            io=deletable_table.io,
        )
    )

    with deletable_table.transaction() as txn:
        with txn.update_snapshot().overwrite() as producer:
            for added_file in (*replacement, delete_file):
                producer.append_data_file(added_file)

    snapshot = deletable_table.current_snapshot()
    assert snapshot is not None
    assert snapshot.summary is not None
    assert snapshot.summary.operation == Operation.OVERWRITE
    added = {
        ManifestContent(manifest.content).name: [
            entry.data_file.content for entry in manifest.fetch_manifest_entry(deletable_table.io)
        ]
        for manifest in snapshot.manifests(deletable_table.io)
        if manifest.added_snapshot_id == snapshot.snapshot_id
    }
    assert added == {"DATA": [DataFileContent.DATA], "DELETES": [DataFileContent.POSITION_DELETES]}
    assert sorted(row["id"] for row in deletable_table.scan().to_arrow().to_pylist()) == [1, 3, 4, 5, 20]


def test_an_append_refuses_a_delete_file(deletable_table: Table) -> None:
    """An append declares that only data was added, so a reader would never apply its deletes."""
    data_file = next(iter(deletable_table.scan().plan_files())).file
    delete_file = write_positional_deletes(deletable_table.io, deletable_table.metadata, [(data_file.file_path, 1)])

    for append in ("fast_append", "merge_append"):
        with deletable_table.transaction() as txn:
            producer = getattr(txn.update_snapshot(), append)()
            with pytest.raises(ValueError, match="An append cannot add POSITION_DELETES files"):
                producer.append_data_file(delete_file)

    assert [row["id"] for row in deletable_table.scan().to_arrow().to_pylist()] == [1, 2, 3, 4, 5]


def test_a_delete_file_is_refused_when_its_data_file_was_rewritten(catalog: Catalog, deletable_table: Table) -> None:
    """A delete file names rows by file and position, so it is only correct while that file exists.

    If compaction rewrites the file first, committing the delete anyway lets the row it deletes
    survive in the rewritten file. PyIceberg retries a commit by replaying it onto the new head, so
    this must be checked at commit time rather than when the positions were resolved.
    """
    data_file = next(iter(deletable_table.scan().plan_files())).file
    delete_file = write_positional_deletes(deletable_table.io, deletable_table.metadata, [(data_file.file_path, 1)])

    tx = deletable_table.transaction()
    update = tx.update_snapshot().overwrite()
    update.append_data_file(delete_file)

    # Compaction rewrites the data file the delete refers to while the delete is in flight.
    other = catalog.load_table(deletable_table.name())
    rewritten = _write_data_file(other, other.scan().to_arrow())
    with other.transaction() as other_tx:
        with other_tx.update_snapshot().overwrite() as rewrite:
            rewrite.delete_data_file(data_file)
            rewrite.append_data_file(rewritten)

    with pytest.raises(ValidationException, match=re.escape(data_file.file_path)):
        update.commit()
        tx.commit_transaction()


def test_a_delete_file_still_commits_beside_an_unrelated_append(catalog: Catalog, deletable_table: Table) -> None:
    """Only the data files a delete names can invalidate it; a concurrent append cannot."""
    data_file = next(iter(deletable_table.scan().plan_files())).file
    delete_file = write_positional_deletes(deletable_table.io, deletable_table.metadata, [(data_file.file_path, 1)])

    tx = deletable_table.transaction()
    update = tx.update_snapshot().overwrite()
    update.append_data_file(delete_file)

    catalog.load_table(deletable_table.name()).append(pa.table({"id": pa.array([6], type=pa.int64())}))

    update.commit()
    tx.commit_transaction()

    assert sorted(row["id"] for row in catalog.load_table(deletable_table.name()).scan().to_arrow().to_pylist()) == [
        1,
        3,
        4,
        5,
        6,
    ]


def _stage_upsert(table: Table, data_file: DataFile, key: int, position: int) -> tuple[Transaction, _OverwriteFiles]:
    """Stage a merge-on-read upsert of one key: delete its row by position and add its replacement."""
    delete_file = write_positional_deletes(table.io, table.metadata, [(data_file.file_path, position)])
    replacement = _write_data_file(table, pa.table({"id": pa.array([key], type=pa.int64())}))

    tx = table.transaction()
    update = tx.update_snapshot().overwrite()
    update.validate_no_conflicting_data_files(EqualTo("id", key))
    update.append_data_file(replacement)
    update.append_data_file(delete_file)
    return tx, update


def test_an_upsert_is_refused_when_a_concurrent_writer_added_the_same_key(catalog: Catalog, deletable_table: Table) -> None:
    """Two upserts of one key both resolve against the same base, so each deletes the original row.

    Replaying the second onto the first would keep both replacement rows. Only the data file the
    first writer added can show the conflict: the data file both delete still exists.
    """
    data_file = next(iter(deletable_table.scan().plan_files())).file
    tx, update = _stage_upsert(deletable_table, data_file, key=3, position=2)

    other = catalog.load_table(deletable_table.name())
    other_tx, other_update = _stage_upsert(other, data_file, key=3, position=2)
    other_update.commit()
    other_tx.commit_transaction()

    with pytest.raises(ValidationException, match="Added data files were found matching the filter"):
        update.commit()
        tx.commit_transaction()

    assert sorted(row["id"] for row in catalog.load_table(deletable_table.name()).scan().to_arrow().to_pylist()) == [
        1,
        2,
        3,
        4,
        5,
    ]


def test_an_upsert_still_commits_beside_a_concurrent_upsert_of_another_key(catalog: Catalog, deletable_table: Table) -> None:
    """The filter scopes the check to the upsert's own keys, so writers on disjoint keys do not conflict."""
    data_file = next(iter(deletable_table.scan().plan_files())).file
    tx, update = _stage_upsert(deletable_table, data_file, key=3, position=2)

    other = catalog.load_table(deletable_table.name())
    other_tx, other_update = _stage_upsert(other, data_file, key=2, position=1)
    other_update.commit()
    other_tx.commit_transaction()

    update.commit()
    tx.commit_transaction()

    assert sorted(row["id"] for row in catalog.load_table(deletable_table.name()).scan().to_arrow().to_pylist()) == [
        1,
        2,
        3,
        4,
        5,
    ]


class _RemoveDeleteFiles(_OverwriteFiles):
    """An overwrite that records the removal of delete files as well as data files.

    ``_OverwriteFiles`` records only data files, and refuses a delete file passed to
    ``delete_data_file``. A maintenance tool that drops delete files no data file needs any more
    lifts that filter, as this does; the manifest writing beneath it is what these tests are about.
    """

    def _deleted_entries(self) -> list[ManifestEntry]:
        assert self._parent_snapshot_id is not None
        previous = self._transaction.table_metadata.snapshot_by_id(self._parent_snapshot_id)
        assert previous is not None
        return [
            ManifestEntry.from_args(
                status=ManifestEntryStatus.DELETED,
                snapshot_id=self._snapshot_id,
                sequence_number=entry.sequence_number,
                file_sequence_number=entry.file_sequence_number,
                data_file=entry.data_file,
            )
            for manifest in previous.manifests(self._io)
            for entry in manifest.fetch_manifest_entry(self._io, discard_deleted=True)
            if entry.data_file in self._deleted_data_files
        ]


def _commit_two_deletes_then_remove_one(table: Table) -> tuple[DataFile, DataFile]:
    """Delete ids 2 and 4 with one delete file each, committed together, then remove the first file.

    Committed together, the two delete files share one delete manifest, so removing one leaves that
    manifest partly emptied and it is rewritten around the other.
    """
    data_file = next(iter(table.scan().plan_files())).file
    removed = write_positional_deletes(table.io, table.metadata, [(data_file.file_path, 1)])
    kept = write_positional_deletes(table.io, table.metadata, [(data_file.file_path, 3)])
    with table.transaction() as txn:
        with txn.update_snapshot().overwrite() as producer:
            producer.append_data_file(removed)
            producer.append_data_file(kept)

    with table.transaction() as txn:
        with _RemoveDeleteFiles(operation=Operation.OVERWRITE, transaction=txn, io=table.io) as producer:
            producer.delete_data_file(removed)
    return removed, kept


def test_a_partly_emptied_delete_manifest_is_rewritten_as_a_delete_manifest(deletable_table: Table) -> None:
    """The manifest rewritten around the surviving delete file must still say it holds deletes.

    Rewritten under the default ``data`` label, the surviving delete file is listed as a data file:
    a reader that plans data files from data manifests takes it for one, and its deletes no longer
    apply.
    """
    removed, kept = _commit_two_deletes_then_remove_one(deletable_table)

    snapshot = deletable_table.current_snapshot()
    assert snapshot is not None
    holding_kept = [
        manifest
        for manifest in snapshot.manifests(deletable_table.io)
        if any(entry.data_file == kept for entry in manifest.fetch_manifest_entry(deletable_table.io))
    ]
    assert len(holding_kept) == 1
    manifest = holding_kept[0]
    assert manifest.content == ManifestContent.DELETES
    with AvroFile[ManifestEntry](deletable_table.io.new_input(manifest.manifest_path)) as avro_file:
        assert avro_file.header.meta["content"] == "deletes", "the manifest list and the file disagree"
    assert sorted(row["id"] for row in deletable_table.scan().to_arrow().to_pylist()) == [1, 2, 3, 5]


def test_the_surviving_delete_keeps_its_sequence_numbers(deletable_table: Table) -> None:
    """A delete file applies to data files at or below its sequence number, so a rewrite keeps it."""
    _, kept = _commit_two_deletes_then_remove_one(deletable_table)
    snapshot = deletable_table.current_snapshot()
    assert snapshot is not None and snapshot.parent_snapshot_id is not None
    parent = deletable_table.metadata.snapshot_by_id(snapshot.parent_snapshot_id)
    assert parent is not None

    def entries_for(source: Snapshot) -> list[ManifestEntry]:
        return [
            entry
            for manifest in source.manifests(deletable_table.io)
            for entry in manifest.fetch_manifest_entry(deletable_table.io)
            if entry.data_file == kept
        ]

    (before,) = entries_for(parent)
    (after,) = entries_for(snapshot)
    assert after.status == ManifestEntryStatus.EXISTING
    assert (after.sequence_number, after.file_sequence_number, after.snapshot_id) == (
        before.sequence_number,
        before.file_sequence_number,
        before.snapshot_id,
    )


def test_a_removed_delete_file_is_recorded_in_a_delete_manifest(deletable_table: Table) -> None:
    """The entry recording a delete file's removal is about a delete file, so it is kept with them.

    Recorded in a ``data`` manifest, it reports a delete file as a removed data file to anything
    that reads removals by manifest content, such as an incremental reader.
    """
    removed, _ = _commit_two_deletes_then_remove_one(deletable_table)

    snapshot = deletable_table.current_snapshot()
    assert snapshot is not None
    recorded = [
        (manifest.content, entry.snapshot_id)
        for manifest in snapshot.manifests(deletable_table.io)
        for entry in manifest.fetch_manifest_entry(deletable_table.io, discard_deleted=False)
        if entry.status == ManifestEntryStatus.DELETED and entry.data_file == removed
    ]
    assert recorded == [(ManifestContent.DELETES, snapshot.snapshot_id)]
    for manifest in snapshot.manifests(deletable_table.io):
        expected = DataFileContent.DATA if manifest.content == ManifestContent.DATA else DataFileContent.POSITION_DELETES
        entries = manifest.fetch_manifest_entry(deletable_table.io, discard_deleted=False)
        assert all(entry.data_file.content == expected for entry in entries), (
            "a manifest's declared content disagrees with the files inside it"
        )


def _commit_equality_delete(table: Table, ids: list[int], partition: Record) -> DataFile:
    """Commit one equality delete on ``id`` under the table's current spec, as a CDC writer would."""
    import pyarrow.parquet as pq

    rows = pa.table({"id": pa.array(ids, type=pa.int64())})
    path = f"{table.location()}/data/eq-delete-{uuid.uuid4()}.parquet"
    with table.io.new_output(path).create() as fh:
        pq.write_table(rows, fh)
    delete_file = DataFile.from_args(
        content=DataFileContent.EQUALITY_DELETES,
        file_path=path,
        file_format=FileFormat.PARQUET,
        partition=partition,
        record_count=len(ids),
        file_size_in_bytes=len(table.io.new_input(path)),
        equality_ids=[table.schema().find_field("id").field_id],
    )
    delete_file.spec_id = table.spec().spec_id
    with table.transaction() as txn:
        with txn.update_snapshot().overwrite() as producer:
            producer.append_data_file(delete_file)
    return delete_file


@pytest.mark.parametrize("then_append", [False, True], ids=["delete_is_head", "append_after_delete"])
@pytest.mark.parametrize("kind", ["position", "equality_partition", "equality_global"])
def test_a_rewrite_is_refused_when_a_concurrent_delete_applies_to_its_files(
    catalog: Catalog, kind: str, then_append: bool
) -> None:
    """A rewrite planned before a delete landed must not commit over it (ZMBNI-318).

    The rewritten files are committed at a higher sequence number than the delete, so it no longer
    applies to them and the rows it removed come back. Commit validation has to see the delete.

    Two things hid it. The validator compared new deletes with the sequence number of the catalog's
    head rather than of the snapshot the rewrite started from, so a delete followed by any other
    commit was older than the comparison and missed (``append_after_delete``). And the delete index
    filed an equality delete as a position delete in its own spec, so a *global* one -- written under
    an unpartitioned spec, here after the table dropped its partitioning -- was never matched
    against data files of another spec.
    """
    catalog.create_namespace("eq")
    schema = Schema(NestedField(1, "id", LongType(), required=False), NestedField(2, "category", StringType(), required=False))
    spec = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="category"))
    table = catalog.create_table("eq.t", schema, partition_spec=spec, properties={"format-version": "2"})
    rows = pa.table(
        {"id": pa.array([1, 2, 3, 4], type=pa.int64()), "category": pa.array(["a", "b", "a", "b"])},
        schema=table.schema().as_arrow(),
    )
    table.append(rows)
    written_under = table.metadata
    if kind == "equality_global":
        with table.update_spec() as update:
            update.remove_field("category")

    planned = catalog.load_table("eq.t")
    doomed = [task.file for task in planned.scan().plan_files() if task.file.partition == Record("b")]
    replacement = list(
        _dataframe_to_data_files(
            table_metadata=written_under, df=rows.filter(pa.compute.equal(rows["category"], "b")), io=planned.io
        )
    )
    for data_file in replacement:
        data_file.spec_id = written_under.default_spec_id

    other = catalog.load_table("eq.t")
    if kind == "position":
        delete_file = write_positional_deletes(
            other.io, other.metadata, [(doomed[0].file_path, 0)], partition=doomed[0].partition, spec_id=doomed[0].spec_id
        )
        with other.transaction() as txn:
            with txn.update_snapshot().overwrite() as producer:
                producer.append_data_file(delete_file)
    else:
        _commit_equality_delete(other, [2], Record("b") if kind == "equality_partition" else Record())
    if then_append:
        other = catalog.load_table("eq.t")
        other.append(pa.table({"id": pa.array([9], type=pa.int64()), "category": pa.array(["a"])}, schema=rows.schema))

    with pytest.raises(ValidationException, match="found new delete for replace data file"):
        with planned.transaction() as txn:
            with txn.update_snapshot().overwrite() as producer:
                for data_file in doomed:
                    producer.delete_data_file(data_file)
                for data_file in replacement:
                    producer.append_data_file(data_file)
