# SPDX-FileCopyrightText: datarecord contributors
#
# SPDX-License-Identifier: MIT

"""Which of a layer's value rows a read ranks, where its rows set different dimensions.

Notes
-----
- [resolving a relation](https://energy-models.github.io/datarecord/reference/resolution/#reading-an-attribute)
"""

import json
from pathlib import Path
from typing import Any

import duckdb
import pytest

from datarecord.mutable import WorkingRecord
from datarecord.schema.schema import Schema
from datarecord.schema.specs import AttributeSpec, Dimension
from tests.fixtures import empty_child, empty_root, write_axis

_SCHEMA = Schema(
    dimensions={
        "entity": Dimension(dtype="str"),
        "scenario": Dimension(dtype="str"),
        "period": Dimension(dtype="int"),
        "timestep": Dimension(dtype="int"),
        "snapshot": Dimension(over={"period": "period", "timestep": "timestep"}),
    },
    attributes={
        "cost": AttributeSpec(dtype="float", dims={"entity", "scenario", "period"}),
        "p": AttributeSpec(dtype="float", dims={"entity", "scenario", "snapshot"}),
    },
    partial=frozenset({"entity", "scenario", "period"}),
)
"""`p` is owned per `period` through `snapshot`'s field, `cost` through its own column."""

_SNAPSHOTS = [{"period": p, "timestep": t} for p in (2030, 2040) for t in (0, 1)]
_S0, _S1, *_ = _SNAPSHOTS
_LABELS: dict[str, list[Any]] = {
    "entity": ["a", "b"],
    "scenario": ["x", "y"],
    "period": [2030, 2040],
    "timestep": [0, 1],
    "snapshot": _SNAPSHOTS,
}
_TYPES = {
    "entity": "VARCHAR",
    "scenario": "VARCHAR",
    "period": "BIGINT",
    "snapshot": "STRUCT(period BIGINT, timestep BIGINT)",
}


def _layered(store, attribute: str, *layers: list[tuple]):
    """A revision of one hand-written layer of `attribute` per entry of `layers`, over a root holding every axis.

    A row is its labels, None for NULL, in the order of the attribute's
    columns, and its value. No writer checks the rows.
    """
    layer = empty_root(store, _SCHEMA)
    for dim, labels in _LABELS.items():
        write_axis(layer, dim, [{dim: label} for label in labels])
    revision = layer.commit()
    columns = _SCHEMA.long_columns_for(attribute)
    dims = [c for c in columns if c in _TYPES]
    for rows in layers:
        layer = empty_child(revision)
        con = duckdb.connect()
        typed = ", ".join(f"{d} {_TYPES[d]}" for d in dims)
        con.execute(f"CREATE TABLE held ({typed}, value DOUBLE)")
        con.executemany(
            f"INSERT INTO held VALUES ({', '.join('?' * (len(dims) + 1))})", rows
        )
        target = Path(layer.dir, "attributes")
        target.mkdir(parents=True)
        con.sql(
            f"SELECT *, '{attribute}' AS attribute, NULL::DOUBLE AS breakpoint FROM held"
        ).select(*columns).to_parquet(str(target / f"{attribute}.parquet"))
        revision = layer.commit()
    return revision


def _rows(record, attribute: str) -> list[tuple]:
    rel = record.attributes[attribute]
    dims = [c for c in rel.columns if c in _TYPES]
    return sorted(rel.select(*dims, "value").fetchall(), key=repr)


def _ranked(record, attribute: str) -> int:
    """How many value rows a read of `attribute` ranks: those entering the windows over `_named`."""
    query = f"EXPLAIN (ANALYZE, FORMAT JSON) {record.attributes[attribute].sql_query()}"
    ops = list(json.loads(record.con.sql(query).fetchall()[0][1])["operator"])
    ranking = []
    while ops:
        op = ops.pop()
        ops += op.get("children", [])
        if op["type"] == "WINDOW" and "bit_or(" in str(op["extra_info"]):
            ranking.append(op["intermediate_rows"])
    assert ranking, (
        "the plan of a layer with rows naming different dimensions ranks rows"
    )
    return sum(ranking)


@pytest.mark.parametrize("working", [False, True], ids=["record", "working"])
@pytest.mark.parametrize(
    ("attribute", "rows"),
    [
        pytest.param(
            "cost",
            [("a", None, None, 1.0), ("b", None, 2030, 2.0), ("b", None, 2040, 3.0)],
            id="different-entities",
        ),
        pytest.param(
            "cost",
            [("a", None, None, 1.0), ("a", None, 2030, 2.0)],
            id="one-entity-named-both-ways",
        ),
        pytest.param(
            "cost",
            [("a", None, None, 1.0), (None, "x", None, 2.0), ("a", "x", None, 3.0)],
            id="crossing-within-the-layer",
        ),
        pytest.param(
            "p",
            [("a", None, None, 1.0), ("a", None, _S0, 2.0), ("a", None, _S1, 3.0)],
            id="multi-dimension-named-both-ways",
        ),
    ],
)
def test_rows_naming_different_dims_at_their_own_labels_are_not_ranked(
    store, attribute, rows, working
):
    """Each row is returned as written, NULL included, so none meets another to rank it against."""
    record = _layered(store, attribute, rows).record
    if working:
        record = WorkingRecord(record)
    assert _rows(record, attribute) == sorted(rows, key=repr), "every row as written"
    assert _ranked(record, attribute) == 0, "no row shares its labels with another"


_PARENT = [(None, None, 2030, 1.0), (None, None, 2040, 1.0)]
"""Crossed by a row naming an entity alone, which gains an overlap row at each period."""


@pytest.mark.parametrize("working", [False, True], ids=["record", "working"])
def test_only_the_rows_at_an_overlap_row_the_layer_names_too_are_ranked(store, working):
    """`(a, 2030)` is an overlap row of `a`'s NULL row and a row of its own; `b` and the rest of `a` are not ranked."""
    own = [("a", None, None, 2.0), ("a", None, 2030, 3.0), ("b", None, None, 4.0)]
    record = _layered(store, "cost", _PARENT, own).record
    if working:
        record = WorkingRecord(record)
    overlaps = [("a", None, 2040, 2.0), ("b", None, 2030, 4.0), ("b", None, 2040, 4.0)]
    assert _rows(record, "cost") == sorted([*_PARENT, *own, *overlaps], key=repr), (
        "the layer's row naming 2030 is kept over its NULL row there"
    )
    assert _ranked(record, "cost") == 2, "only the two rows at (a, 2030)"


def test_a_stored_pair_crossing_at_an_overlap_row_fails_the_read(store):
    """Both rows reach `(a, x, 2030)` over the parent's row, and the layer holds no row naming all three."""
    parent = [(None, "x", 2030, 1.0)]
    own = [("a", "x", None, 2.0), ("a", None, 2030, 3.0)]
    record = _layered(store, "cost", parent, own).record
    with pytest.raises(
        duckdb.Error,
        match="'cost' covering entity=a, scenario=x, period=2030, where each names",
    ):
        _rows(record, "cost")


def test_a_stored_twin_at_an_overlap_row_fails_the_read(store):
    """Two rows of the layer name `(a, 2030)`, where its NULL row has an overlap row."""
    own = [("a", None, None, 2.0), ("a", None, 2030, 3.0), ("a", None, 2030, 4.0)]
    record = _layered(store, "cost", _PARENT, own).record
    with pytest.raises(
        duckdb.Error, match="'cost' covering entity=a, .*same dimensions"
    ):
        _rows(record, "cost")


def test_an_overlap_row_naming_a_field_alone_fails_the_read(store):
    """`a`'s NULL row has an overlap row at 2030, a label `snapshot` cannot hold without a timestep.

    Both come back with `snapshot` NULL, so the read fails rather than return the row twice.
    """
    parent = [(None, None, _S0, 1.0)]
    own = [("a", None, None, 2.0), ("a", None, _S0, 2.0)]
    record = _layered(store, "p", parent, own).record
    with pytest.raises(
        duckdb.Error, match="'p' covering entity=a, .*snapshot=NULL.*same dimensions"
    ):
        _rows(record, "p")
