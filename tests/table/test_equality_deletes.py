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
"""Reading a table that carries equality deletes.

The rules are the spec's "Scan Planning" and "Equality Delete Files": a delete applies to data files
with a strictly lower data sequence number; under an unpartitioned spec it applies to every
partition, otherwise to its own; a row is deleted when every equality field equals a delete row's,
null equal to null and NaN to NaN.
"""

import math
import uuid
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pyiceberg.catalog import Catalog
from pyiceberg.io.pyarrow import schema_to_pyarrow
from pyiceberg.manifest import DataFile, DataFileContent, FileFormat
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.transforms import IdentityTransform
from pyiceberg.typedef import Record
from pyiceberg.types import DoubleType, IntegerType, LongType, NestedField, StringType, StructType

SCHEMA = Schema(
    NestedField(1, "id", IntegerType(), required=False),
    NestedField(2, "category", StringType(), required=False),
    NestedField(3, "score", DoubleType(), required=False),
)
UNPARTITIONED = PartitionSpec()
NO_PARTITION = Record()
CATEGORY = PartitionSpec(PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="category"))


def _rows(ids: list[int | None], categories: list[str | None], scores: list[float | None] | None = None) -> pa.Table:
    return pa.table(
        {
            "id": pa.array(ids, type=pa.int32()),
            "category": pa.array(categories, type=pa.string()),
            "score": pa.array(scores if scores is not None else [float(i or 0) for i in ids], type=pa.float64()),
        }
    )


def _table(catalog: Catalog, spec: PartitionSpec = UNPARTITIONED, schema: Schema = SCHEMA) -> Table:
    catalog.create_namespace("eq")
    return catalog.create_table("eq.t", schema, partition_spec=spec, properties={"format-version": "2"})


def _delete(table: Table, values: dict[str, list[Any]], partition: Record = NO_PARTITION) -> DataFile:
    """Commit one equality delete file on ``values``' columns under the table's current spec."""
    columns = list(values)
    delete_schema = table.schema().select(*columns)
    rows = pa.table(values, schema=schema_to_pyarrow(delete_schema))
    path = f"{table.location()}/data/eq-delete-{uuid.uuid4()}.parquet"
    with table.io.new_output(path).create() as fh:
        pq.write_table(rows, fh)
    delete_file = DataFile.from_args(
        content=DataFileContent.EQUALITY_DELETES,
        file_path=path,
        file_format=FileFormat.PARQUET,
        partition=partition,
        record_count=rows.num_rows,
        file_size_in_bytes=len(table.io.new_input(path)),
        equality_ids=[delete_schema.find_field(name).field_id for name in columns],
    )
    delete_file.spec_id = table.spec().spec_id
    with table.transaction() as txn:
        with txn.update_snapshot().overwrite() as producer:
            producer.append_data_file(delete_file)
    return delete_file


def _ids(table: Table, **scan: Any) -> list[Any]:
    return sorted(table.scan(**scan).to_arrow().column("id").to_pylist(), key=lambda v: (v is None, v))


def test_an_equality_delete_removes_the_rows_it_names(catalog: Catalog) -> None:
    table = _table(catalog)
    table.append(_rows([1, 2, 3, 4], ["a", "b", "a", "b"]))

    _delete(table, {"id": [2, 4]})

    assert _ids(table) == [1, 3]
    assert table.scan().count() == 2


def test_it_does_not_reach_rows_written_after_it(catalog: Catalog) -> None:
    """A delete applies only at a strictly lower data sequence number: a later write of the key stays."""
    table = _table(catalog)
    table.append(_rows([1, 2], ["a", "a"]))
    _delete(table, {"id": [2]})
    table.append(_rows([2], ["a"]))

    assert _ids(table) == [1, 2]


def test_a_partitioned_delete_applies_within_its_partition(catalog: Catalog) -> None:
    table = _table(catalog, CATEGORY)
    table.append(_rows([1, 2, 3, 4], ["a", "b", "a", "b"]))

    _delete(table, {"id": [1, 2]}, partition=Record("b"))

    assert _ids(table) == [1, 3, 4], "only b's 2 goes; a's 1 is out of the delete's partition"


def test_a_delete_under_an_unpartitioned_spec_applies_to_every_spec(catalog: Catalog) -> None:
    table = _table(catalog, CATEGORY)
    table.append(_rows([1, 2, 3, 4], ["a", "b", "a", "b"]))
    with table.update_spec() as update:
        update.remove_field("category")
    table.append(_rows([5], ["a"]))

    _delete(table, {"id": [1, 2, 5]})

    assert _ids(table) == [3, 4]


def test_a_null_key_deletes_null_rows_and_nan_deletes_nan(catalog: Catalog) -> None:
    table = _table(catalog)
    table.append(_rows([1, 2, None, 4], ["a", "b", "c", "d"], scores=[1.0, math.nan, 3.0, None]))

    _delete(table, {"id": [None]})
    _delete(table, {"score": [math.nan, None]})

    assert _ids(table) == [1]


def test_a_multi_column_key_needs_every_column_to_match(catalog: Catalog) -> None:
    table = _table(catalog)
    table.append(_rows([1, 1, 2, 2, None], ["a", "b", "a", "b", "b"]))

    _delete(table, {"id": [1, 2, None], "category": ["b", "x", "b"]})

    rows = sorted((row["id"], row["category"]) for row in table.scan().to_arrow().to_pylist() if row["id"] is not None)
    assert rows == [(1, "a"), (2, "a"), (2, "b")]
    assert table.scan().count() == 3, "(None, b) is deleted: null equals null within a tuple too"


def test_a_key_column_need_not_be_projected_or_survive_a_rename(catalog: Catalog) -> None:
    table = _table(catalog)
    table.append(_rows([1, 2, 3], ["a", "b", "c"]))
    _delete(table, {"id": [2]})
    with table.update_schema() as update:
        update.rename_column("id", "key")

    projected = table.scan(selected_fields=("category",)).to_arrow()

    assert projected.column_names == ["category"]
    assert sorted(projected.column("category").to_pylist()) == ["a", "c"]


def test_a_promoted_key_type_still_matches(catalog: Catalog) -> None:
    table = _table(catalog)
    table.append(_rows([1, 2, 3], ["a", "b", "c"]))
    _delete(table, {"id": [2]})
    with table.update_schema() as update:
        update.update_column("id", LongType())
    _delete(table, {"id": [3]})

    assert _ids(table) == [1]


def test_a_key_column_added_after_a_file_reads_as_null_there(catalog: Catalog) -> None:
    """A data file written before the column existed holds null in it, so only a null key deletes there."""
    table = _table(catalog)
    table.append(_rows([1, 2], ["a", "b"]))
    with table.update_schema() as update:
        update.add_column("region", StringType())
    _delete(table, {"region": ["eu"]})
    assert _ids(table) == [1, 2]

    _delete(table, {"region": [None]})
    assert _ids(table) == []


def test_a_row_filter_and_position_deletes_combine_with_it(catalog: Catalog) -> None:
    from pyiceberg.io.pyarrow import write_positional_deletes

    table = _table(catalog)
    table.append(_rows([1, 2, 3, 4, 5], ["a"] * 5))
    data_file = next(iter(table.scan().plan_files())).file
    positional = write_positional_deletes(table.io, table.metadata, [(data_file.file_path, 0)])
    with table.transaction() as txn:
        with txn.update_snapshot().overwrite() as producer:
            producer.append_data_file(positional)
    _delete(table, {"id": [3]})

    assert _ids(table) == [2, 4, 5]
    assert _ids(table, row_filter="id >= 3") == [4, 5]
    assert table.scan(row_filter="id >= 3").count() == 2


def test_a_delete_on_a_dropped_field_is_refused(catalog: Catalog) -> None:
    """Ignoring it would return the rows it deletes, so the scan refuses instead."""
    table = _table(catalog)
    table.append(_rows([1, 2], ["a", "b"]))
    _delete(table, {"category": ["a"]})
    with table.update_schema() as update:
        update.delete_column("category")

    with pytest.raises(ValueError, match="no longer has"):
        table.scan().to_arrow()


def test_a_delete_on_a_nested_field_is_refused() -> None:
    from pyiceberg.io.pyarrow import _equality_key_fields

    schema = Schema(
        NestedField(1, "id", IntegerType(), required=False),
        NestedField(2, "location", StructType(NestedField(3, "city", StringType(), required=False)), required=False),
    )
    delete_file = DataFile.from_args(
        content=DataFileContent.EQUALITY_DELETES,
        file_path="file:///eq.parquet",
        file_format=FileFormat.PARQUET,
        partition=Record(),
        record_count=1,
        file_size_in_bytes=1,
        equality_ids=[3],
    )

    with pytest.raises(NotImplementedError, match="nested field"):
        _equality_key_fields(schema, delete_file)
