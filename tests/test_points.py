# SPDX-FileCopyrightText: datarecord contributors
#
# SPDX-License-Identifier: MIT

"""An attribute with points: a list of points at each coordinate, each with named values."""

from __future__ import annotations

from dataclasses import dataclass, field

import duckdb
import pandas as pd
import pytest

from datarecord import AttributeSpec, Dimension, Points, PointValue, Schema, settle

COST = Points(
    index="cost_point",
    values={
        "p": PointValue(dtype="float", unit="MW"),
        "eur": PointValue(dtype="float", unit="EUR/h"),
    },
)


def _schema(points: Points = COST) -> Schema:
    return Schema(
        dimensions={"entity": Dimension(), "scenario": Dimension()},
        attributes={
            "cost": AttributeSpec(dims={"entity", "scenario"}, points=points),
            "p_nom": AttributeSpec(dtype="float", dims={"entity"}),
        },
        partial=frozenset({"entity", "scenario"}),
    )


@dataclass
class _Layer:
    """One layer's frames, as `write_layer` reads them."""

    schema: Schema
    con: duckdb.DuckDBPyConnection
    frames: dict[str, pd.DataFrame] = field(default_factory=dict)
    labels: dict[str, list[str]] = field(default_factory=dict)

    def axes(self) -> set[str]:
        return set(self.labels)

    def axis(self, dim: str):
        if dim not in self.labels:
            return None
        return self.con.from_df(pd.DataFrame({dim: self.labels[dim]}))

    def attributes(self) -> set[str]:
        return set(self.frames)

    def attribute(self, name: str):
        if name not in self.frames:
            return None
        df = self.frames[name].copy()
        df["attribute"] = name
        for d in self.schema.dimensions_of(name):
            if d not in df:
                df[d] = pd.Series([None] * len(df), dtype="string")
        return self.con.from_df(df[list(self.schema.long_columns_for(name))])


def _curve(entity: str | None, points: list[tuple[float, float]], **dims) -> list[dict]:
    return [
        {"entity": entity, "cost_point": i, "p": p, "eur": e, **dims}
        for i, (p, e) in enumerate(points)
    ]


def _root(store, cost: list[dict]):
    layer = _Layer(
        _schema(),
        store.workspace.con,
        {"cost": pd.DataFrame(cost)},
        {"entity": ["gas", "coal"], "scenario": ["base", "high"]},
    )
    return store.commit(layer, parent=None)


def _child(parent, cost: list[dict]):
    layer = _Layer(_schema(), parent.store.workspace.con, {"cost": pd.DataFrame(cost)})
    return parent.store.commit(layer, parent=parent)


def _lists(record, labels: bool = False) -> dict[tuple, list[tuple]]:
    """Each coordinate's list, as `(p, eur)` pairs in index order."""
    rel = record.attributes["cost"]
    if labels:
        dims = record.dimensions
        rel = settle(
            rel,
            {d: dims[d] for d in ("entity", "scenario")},
            record.flags()["cost"],
            points=record.schema.tail_of("cost"),
        )
    df = rel.order("entity, scenario, cost_point").df()
    out: dict[tuple, list[tuple]] = {}
    for row in df.itertuples():
        out.setdefault((row.entity, row.scenario), []).append((row.p, row.eur))
    return out


def test_a_list_reads_back_in_index_order(store):
    """The file holds the index and each named value, and the read returns them as written."""
    revision = _root(
        store, _curve("gas", [(0, 0), (50, 35), (80, 60)], scenario="base")
    )

    rel = revision.record.attributes["cost"]
    assert rel.columns == [
        "entity",
        "scenario",
        "attribute",
        "cost_point",
        "p",
        "eur",
    ], "the long columns are the dims, then the attribute, the index and each value"
    assert _lists(revision.record) == {
        ("gas", "base"): [(0.0, 0.0), (50.0, 35.0), (80.0, 60.0)]
    }, "one coordinate, three points"


def test_a_child_list_replaces_the_parents_whole(store):
    """The index is not in the owner map's index, so one layer owns a coordinate's whole list."""
    root = _root(
        store,
        [
            *_curve("gas", [(0, 0), (50, 35), (80, 60)], scenario="base"),
            *_curve("coal", [(0, 0), (100, 30)], scenario="base"),
        ],
    )
    child = _child(root, _curve("gas", [(0, 0), (90, 70)], scenario="base"))

    assert _lists(child.record) == {
        ("coal", "base"): [(0.0, 0.0), (100.0, 30.0)],
        ("gas", "base"): [(0.0, 0.0), (90.0, 70.0)],
    }, (
        "gas takes the child's two points and none of the parent's third; coal is untouched"
    )
    assert child.record.flags()["cost"].breakpoints, "the flag sees a list"


def test_a_broadcast_list_reaches_every_label_and_a_named_one_wins_whole(store):
    """A list with `entity` NULL is every entity's; a list naming one entity replaces it there whole."""
    root = _root(store, _curve(None, [(0, 0), (50, 35), (80, 60)], scenario="base"))
    child = _child(root, _curve("gas", [(0, 0), (90, 70)], scenario="base"))

    assert _lists(child.record, labels=True) == {
        ("coal", "base"): [(0.0, 0.0), (50.0, 35.0), (80.0, 60.0)],
        ("gas", "base"): [(0.0, 0.0), (90.0, 70.0)],
    }, "coal takes the broadcast list, gas its own, never a mix of the two"


def test_a_contested_coordinate_keeps_the_more_specific_list_whole(store):
    """The read ranks a layer's two lists where they meet at an overlap row, and keeps one whole."""
    root = _root(store, _curve(None, [(0, 0), (50, 35), (80, 60)], scenario="base"))
    child = _child(
        root,
        [
            *_curve("gas", [(0, 1), (40, 20), (70, 50)], scenario=None),
            *_curve("gas", [(0, 0), (90, 70)], scenario="base"),
        ],
    )

    lists = _lists(child.record, labels=True)
    assert lists[("gas", "base")] == [(0.0, 0.0), (90.0, 70.0)], (
        "gas at base takes the list naming both, not points of the list naming gas alone"
    )
    assert lists[("gas", "high")] == [(0.0, 1.0), (40.0, 20.0), (70.0, 50.0)], (
        "gas elsewhere takes the list naming gas alone"
    )


@pytest.mark.parametrize(
    ("rows", "refusal"),
    [
        pytest.param(
            [
                {"entity": "gas", "cost_point": 0, "p": 0.0, "eur": 0.0},
                {"entity": "gas", "cost_point": 2, "p": 80.0, "eur": 60.0},
            ],
            "runs 0..2 over 2 rows",
            id="gap",
        ),
        pytest.param(
            [
                {"entity": "gas", "cost_point": 1, "p": 0.0, "eur": 0.0},
                {"entity": "gas", "cost_point": 2, "p": 80.0, "eur": 60.0},
            ],
            "runs 1..2 over 2 rows",
            id="starts-late",
        ),
        pytest.param(
            [
                {"entity": "gas", "cost_point": 0, "p": 0.0, "eur": 0.0},
                {"entity": "gas", "cost_point": 0, "p": 80.0, "eur": 60.0},
            ],
            "they name the same dimensions",
            id="repeat",
        ),
        pytest.param(
            [
                {"entity": "gas", "cost_point": 0, "p": 0.0, "eur": None},
                {"entity": "gas", "cost_point": 1, "p": 80.0, "eur": 60.0},
            ],
            "a value is NULL",
            id="null-value",
        ),
    ],
)
def test_a_broken_list_is_refused_on_write(store, rows, refusal):
    with pytest.raises(ValueError, match=refusal):
        _root(store, rows)


@pytest.mark.parametrize(
    ("points", "refusal"),
    [
        pytest.param(
            Points(index="entity", values={"p": PointValue(dtype="float")}),
            "named like a dimension",
            id="index-is-a-dimension",
        ),
        pytest.param(
            Points(index="cost_point", values={"value": PointValue(dtype="float")}),
            "a column datarecord writes",
            id="value-named-value",
        ),
    ],
)
def test_a_points_column_that_would_clash_is_refused(points, refusal):
    with pytest.raises(ValueError, match=refusal):
        _schema(points)


@pytest.mark.parametrize(
    ("points", "compatible"),
    [
        pytest.param(
            Points(
                index="cost_point",
                values={
                    "p": PointValue(dtype="float", unit="kW"),
                    "eur": PointValue(dtype="float", description="running cost"),
                },
            ),
            True,
            id="unit-and-description",
        ),
        pytest.param(
            Points(
                index="cost_point",
                values={**COST.values, "heat": PointValue(dtype="float")},
            ),
            False,
            id="a-value-added",
        ),
        pytest.param(
            Points(index="point", values=COST.values),
            False,
            id="index-renamed",
        ),
    ],
)
def test_what_a_file_holds_decides_compatibility(points, compatible):
    problems = _schema(points).compatible_with(_schema())
    assert (not problems) == compatible, problems


def test_the_manifest_keeps_the_points(store):
    revision = _root(store, _curve("gas", [(0, 0), (50, 35)], scenario="base"))
    assert revision.manifest.schema.attributes["cost"].points == COST, (
        "the index, each value, its dtype and unit survive the manifest"
    )


@pytest.mark.parametrize(
    "extra",
    [
        pytest.param({"dtype": "float"}, id="dtype-beside-points"),
        pytest.param({"default": 0.0}, id="default"),
        pytest.param({"default_by": {"entity.kind": {"gas": 0.0}}}, id="default-by"),
    ],
)
def test_an_attribute_with_points_takes_no_dtype_or_default(extra):
    with pytest.raises(ValueError, match="exactly one of|takes no"):
        AttributeSpec(dims={"entity"}, points=COST, **extra)
