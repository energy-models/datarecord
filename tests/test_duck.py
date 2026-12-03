# SPDX-FileCopyrightText: datarecord contributors
#
# SPDX-License-Identifier: MIT

"""The relation helpers of `datarecord.duck`."""

import json

import pyarrow as pa
import pytest

from datarecord.duck import sized_reader

_SCHEMA = pa.schema([("x", pa.int64())])
_ROWS = 10_000


def _batches() -> list[pa.RecordBatch]:
    return [
        pa.record_batch([pa.array(range(start, start + 1_000))], schema=_SCHEMA)
        for start in range(0, _ROWS, 1_000)
    ]


@pytest.mark.parametrize(
    ("stream", "estimate"),
    [
        (lambda: sized_reader(_SCHEMA, _batches, _ROWS), _ROWS),
        (lambda: pa.RecordBatchReader.from_batches(_SCHEMA, _batches()), 1),
    ],
    ids=["sized", "bare"],
)
def test_a_sized_reader_is_estimated_at_its_rows(workspace, stream, estimate):
    """A join hashes the smaller side only if a stream is not estimated at one row."""
    rel = workspace.con.from_arrow(stream())
    plan = workspace.con.sql(f"EXPLAIN (FORMAT JSON) {rel.sql_query()}")
    root = json.loads(plan.fetchall()[0][1])[0]
    assert int(root["extra_info"]["Estimated Cardinality"]) == estimate
    assert len(rel) == _ROWS, "the estimate leaves the rows as they are"


def test_a_sized_reader_is_scanned_again(workspace):
    """A query that names the rows twice scans them twice, as the PyPSA tool's results layer does."""
    made = []

    def batches():
        made.append(1)
        yield from _batches()

    rel = workspace.con.from_arrow(sized_reader(_SCHEMA, batches, _ROWS))
    joined = rel.set_alias("a").join(rel.set_alias("b"), "x", how="semi")
    assert len(joined) == _ROWS
    assert len(rel) == _ROWS, "a later read makes the batches again"
    assert len(made) >= 3, "each scan calls `batches`"
