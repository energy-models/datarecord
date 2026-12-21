# SPDX-FileCopyrightText: datarecord contributors
#
# SPDX-License-Identifier: MIT

"""Attributes over a position: lists at each coordinate, a group of them written together."""

from __future__ import annotations

from dataclasses import dataclass, field

import duckdb
import pandas as pd
import pytest

from datarecord import AttributeSpec, Dimension, Position, Schema, settle

GROUP = ("cost_eur", "cost_p")


def _schema(**changed: AttributeSpec) -> Schema:
    return Schema(
        dimensions={"entity": Dimension(), "scenario": Dimension()},
        positions={"cost_point": Position(description="A corner of a cost curve.")},
        attributes={
            "cost_p": AttributeSpec(
                dtype="float",
                dims={"entity", "scenario"},
                position="cost_point",
                unit="MW",
            ),
            "cost_eur": AttributeSpec(
                dtype="float",
                dims={"entity", "scenario"},
                position="cost_point",
                unit="EUR/h",
            ),
            "p_nom": AttributeSpec(dtype="float", dims={"entity"}),
            **changed,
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


def _curve(entity, points, **dims) -> dict[str, pd.DataFrame]:
    """The rows of `cost_p` and `cost_eur` for one list of `(p, eur)` points."""
    rows = [{"entity": entity, "cost_point": i, **dims} for i in range(len(points))]
    return {
        "cost_p": pd.DataFrame([{**r, "value": p} for r, (p, _) in zip(rows, points)]),
        "cost_eur": pd.DataFrame(
            [{**r, "value": e} for r, (_, e) in zip(rows, points)]
        ),
    }


def _both(*curves: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    return {a: pd.concat([c[a] for c in curves], ignore_index=True) for a in GROUP}


LABELS = {"entity": ["gas", "coal"], "scenario": ["base", "high"]}


def _root(store, frames, schema=None):
    layer = _Layer(schema or _schema(), store.workspace.con, frames, LABELS)
    return store.commit(layer, parent=None)


def _child(parent, frames):
    layer = _Layer(_schema(), parent.store.workspace.con, frames)
    return parent.store.commit(layer, parent=parent)


def _lists(record, labels: bool = False) -> dict[tuple, list[tuple]]:
    """Each coordinate's list, as `(p, eur)` pairs in position order, joining the group's two attributes."""
    rels = {}
    for a in GROUP:
        rel = record.attributes[a]
        if labels:
            rel = settle(
                rel,
                {d: record.dimensions[d] for d in ("entity", "scenario")},
                record.flags()[a],
                points=record.schema.tail_of(a),
            )
        rels[a] = rel.df()
    keys = ["entity", "scenario", "cost_point"]
    joined = rels["cost_p"].merge(
        rels["cost_eur"], on=keys, how="outer", suffixes=("_p", "_eur")
    )
    out: dict[tuple, list[tuple]] = {}
    for row in joined.sort_values(keys).itertuples():
        out.setdefault((row.entity, row.scenario), []).append(
            (row.value_p, row.value_eur)
        )
    return out


def test_a_list_reads_back_in_position_order(store):
    revision = _root(
        store, _curve("gas", [(0, 0), (50, 35), (80, 60)], scenario="base")
    )
    assert revision.record.attributes["cost_p"].columns == [
        "entity",
        "scenario",
        "attribute",
        "cost_point",
        "value",
    ], "the long columns are the dims, then the attribute, the position and the value"
    assert _lists(revision.record) == {
        ("gas", "base"): [(0.0, 0.0), (50.0, 35.0), (80.0, 60.0)]
    }, "one coordinate, three numbers, both attributes"


def test_a_child_group_replaces_the_parents_lists_whole(store):
    root = _root(
        store,
        _both(
            _curve("gas", [(0, 0), (50, 35), (80, 60)], scenario="base"),
            _curve("coal", [(0, 0), (100, 30)], scenario="base"),
        ),
    )
    child = _child(root, _curve("gas", [(0, 0), (90, 70)], scenario="base"))
    assert _lists(child.record) == {
        ("coal", "base"): [(0.0, 0.0), (100.0, 30.0)],
        ("gas", "base"): [(0.0, 0.0), (90.0, 70.0)],
    }, "gas takes the child's two numbers in both attributes; coal is untouched"
    assert child.record.flags()["cost_p"].breakpoints, "the flag sees a list"


def test_a_broadcast_group_reaches_every_label_and_a_named_one_wins_whole(store):
    root = _root(store, _curve(None, [(0, 0), (50, 35), (80, 60)], scenario="base"))
    child = _child(root, _curve("gas", [(0, 0), (90, 70)], scenario="base"))
    assert _lists(child.record, labels=True) == {
        ("coal", "base"): [(0.0, 0.0), (50.0, 35.0), (80.0, 60.0)],
        ("gas", "base"): [(0.0, 0.0), (90.0, 70.0)],
    }, "coal takes the broadcast lists, gas its own, never a mix"


def test_a_contested_coordinate_keeps_the_more_specific_lists_whole(store):
    root = _root(store, _curve(None, [(0, 0), (50, 35), (80, 60)], scenario="base"))
    child = _child(
        root,
        _both(
            _curve("gas", [(0, 1), (40, 20), (70, 50)], scenario=None),
            _curve("gas", [(0, 0), (90, 70)], scenario="base"),
        ),
    )
    lists = _lists(child.record, labels=True)
    assert lists[("gas", "base")] == [(0.0, 0.0), (90.0, 70.0)], (
        "gas at base takes the lists naming both"
    )
    assert lists[("gas", "high")] == [(0.0, 1.0), (40.0, 20.0), (70.0, 50.0)], (
        "gas elsewhere takes the lists naming gas alone"
    )


def _without(frames, attribute):
    return {a: f for a, f in frames.items() if a != attribute}


def _shortened(frames, attribute):
    return {**frames, attribute: frames[attribute].iloc[:-1]}


def _renumbered(frames, attribute, numbers):
    df = frames[attribute].copy()
    df["cost_point"] = numbers
    return {**frames, attribute: df}


def _nulled(frames, attribute):
    df = frames[attribute].copy()
    df.loc[0, "value"] = None
    return {**frames, attribute: df}


CURVE = _curve("gas", [(0, 0), (50, 35), (80, 60)], scenario="base")


@pytest.mark.parametrize(
    ("frames", "refusal"),
    [
        pytest.param(_without(CURVE, "cost_eur"), "without", id="a-member-alone"),
        pytest.param(_shortened(CURVE, "cost_eur"), "lacks", id="a-member-shorter"),
        pytest.param(_renumbered(CURVE, "cost_p", [0, 2, 3]), "runs 0..3", id="gap"),
        pytest.param(
            _renumbered(CURVE, "cost_p", [1, 2, 3]), "runs 1..3", id="starts-late"
        ),
        pytest.param(
            _renumbered(CURVE, "cost_p", [0, 0, 1]), "same dimensions", id="repeat"
        ),
        pytest.param(_nulled(CURVE, "cost_eur"), "a value is NULL", id="null-value"),
    ],
)
def test_a_broken_list_or_split_group_is_refused_on_write(store, frames, refusal):
    with pytest.raises(ValueError, match=refusal):
        _root(store, frames)


def test_a_child_writing_one_member_of_a_group_is_refused(store):
    """x without y in a deeper layer would pair it with the parent's y."""
    root = _root(store, CURVE)
    with pytest.raises(ValueError, match="without"):
        _child(
            root,
            _without(_curve("gas", [(0, 0), (90, 70)], scenario="base"), "cost_eur"),
        )


def test_attributes_over_one_position_with_other_dims_are_no_group(store):
    """A per-entity x beside a per-scenario y is allowed, and nothing checks that their lengths agree."""
    schema = _schema(
        cost_p=AttributeSpec(dtype="float", dims={"entity"}, position="cost_point")
    )
    frames = {
        "cost_p": pd.DataFrame(
            {"entity": ["gas"] * 3, "cost_point": [0, 1, 2], "value": [0.0, 50.0, 80.0]}
        ),
        "cost_eur": _curve("gas", [(0, 0), (90, 70)], scenario="base")["cost_eur"],
    }
    assert schema.group_of("cost_p") == ("cost_p",), (
        "different dimensions make no group"
    )
    revision = _root(store, frames, schema)
    assert len(revision.record.attributes["cost_p"].df()) == 3, (
        "x keeps three numbers while y at (gas, base) has two: the write accepts it"
    )


@pytest.mark.parametrize(
    ("schema", "refusal"),
    [
        pytest.param(
            lambda: Schema(
                dimensions={"entity": Dimension()},
                positions={"entity": Position()},
            ),
            "named like a dimension",
            id="position-is-a-dimension",
        ),
        pytest.param(
            lambda: Schema(
                dimensions={"entity": Dimension()},
                attributes={
                    "x": AttributeSpec(
                        dtype="float", dims={"entity"}, position="nowhere"
                    )
                },
            ),
            "undeclared position",
            id="undeclared",
        ),
        pytest.param(
            lambda: AttributeSpec(dtype="float", position="cost_point", default=0.0),
            "takes no",
            id="default",
        ),
    ],
)
def test_a_position_that_would_clash_is_refused(schema, refusal):
    with pytest.raises(ValueError, match=refusal):
        schema()


def test_moving_an_attribute_to_another_position_is_incompatible():
    moved = _schema().model_copy(
        update={
            "positions": {"cost_point": Position(), "point": Position()},
            "attributes": {
                **_schema().attributes,
                "cost_p": AttributeSpec(
                    dtype="float", dims={"entity", "scenario"}, position="point"
                ),
            },
        }
    )
    assert Schema.model_validate(moved.model_dump()).compatible_with(_schema()), (
        "a file numbered by another column is incompatible"
    )


def test_the_manifest_keeps_the_positions(store):
    revision = _root(store, CURVE)
    assert revision.manifest.schema.positions == _schema().positions, (
        "positions survive"
    )
    assert revision.manifest.schema.attributes["cost_p"].position == "cost_point"
