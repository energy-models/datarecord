# SPDX-FileCopyrightText: datarecord contributors
#
# SPDX-License-Identifier: MIT

"""Each accessor holds one section: `dimensions`, `properties`, per-category `flags`.

Notes
-----
- [where a value lives](https://energy-models.github.io/datarecord/reference/format/#where-a-value-lives)
"""

import pandas as pd
import pytest
from duckdb import DuckDBPyRelation

from datarecord.mutable import WorkingRecord
from datarecord.schema.schema import Schema
from datarecord.schema.specs import AttributeSpec, Dimension, PropertySpec
from tests.fixtures import empty_root


@pytest.fixture(scope="module")
def schema():
    """`sign` defaults by type, `Link` a type no label has.

    `x` is an attribute and a property of `bus`, `bus` a dim and a property of
    `entity`.
    """
    return Schema(
        dimensions={
            "entity": Dimension(dtype="str"),
            "bus": Dimension(dtype="str"),
            "snapshot": Dimension(dtype="int"),
            "ctype": Dimension(one_of=["Generator", "Link", "Load"]),
            "connection": Dimension(over={"entity": "entity", "bus": "bus"}),
        },
        properties={
            "entity": {
                "ctype": PropertySpec(one_of="ctype"),
                "carrier": PropertySpec(dtype="str", default=""),
                "sign": PropertySpec(
                    dtype="float",
                    default=1.0,
                    default_by={"entity.ctype": {"Load": -1.0}},
                ),
                "control": PropertySpec(dtype="str", default="PQ"),
                "bus": PropertySpec(dtype="str"),
            },
            "bus": {"x": PropertySpec(dtype="float")},
            "connection": {"role": PropertySpec(dtype="str")},
        },
        attributes={
            "p_max_pu": AttributeSpec(dtype="float", dims={"entity", "snapshot"}),
            "p_set": AttributeSpec(dtype="float", dims={"entity", "snapshot"}),
            "efficiency": AttributeSpec(dtype="float", dims={"connection"}),
            "x": AttributeSpec(dtype="float", dims={"entity"}),
        },
        partial=frozenset({"entity", "connection"}),
    )


@pytest.fixture(scope="module")
def revision(module_store, schema):
    """A generator and a load, each connected to one bus; the generator's `p_max_pu` and the load's `p_set` set."""
    root = empty_root(module_store, schema).commit()
    staged = WorkingRecord(root.record)
    staged.add("entity", ["g1"], ctype="Generator", carrier="wind")
    staged.add("entity", ["l1"], ctype="Load")
    staged.add("bus", ["b0"])
    staged.add(
        "connection",
        pd.DataFrame({"entity": ["g1", "l1"], "bus": ["b0", "b0"], "role": "bus"}),
    )
    staged.set("p_max_pu", 0.9, ctype="Generator")
    staged.set("p_set", 1.0, entity="l1")
    staged.set("efficiency", 0.5, entity="l1", bus="b0")
    return root.store.commit(staged)


@pytest.fixture(scope="module")
def record(revision):
    return revision.record


def _rows(rel: DuckDBPyRelation) -> dict:
    """`rel` as `entity -> {column: value}`."""
    rows = rel.to_arrow_table().to_pylist()
    return {r.pop("entity"): r for r in rows}


def test_an_axis_frame_is_its_column_only(record):
    assert record.dimensions["entity"].columns == ["entity"]


def test_properties_hold_stored_values_without_defaults(record):
    rows = _rows(record.properties["entity"])
    assert rows["g1"]["carrier"] == "wind"
    assert rows["l1"]["sign"] is None, "a stored-only read applies no default_by"
    assert "role" in record.properties["connection"].columns, (
        "a multi-dim's property is read off its axis"
    )
    assert "role" not in record.properties["entity"].columns


def test_flags_refuse_a_plain_property(record):
    with pytest.raises(ValueError, match="categorize no dimension"):
        record.flags(carrier="wind")


def test_flags_per_category_hold_the_rows_reaching_its_labels(record):
    assert set(record.flags()) == {"p_max_pu", "p_set", "efficiency"}
    assert set(record.flags(ctype="Load")) == {"p_set", "efficiency"}, (
        "p_max_pu was set on generators; efficiency reaches l1 through connection"
    )
    assert set(record.flags(ctype="Generator")) == {"p_max_pu"}, (
        "p_set has no row on a generator"
    )


def test_a_scalar_property_reaches_labels_added_in_the_same_record(record):
    staged = WorkingRecord(record)
    staged.add("entity", ["g2"], ctype="Generator")
    staged.set("entity.carrier", "solar")
    carriers = {e: r["carrier"] for e, r in _rows(staged.properties["entity"]).items()}
    assert carriers == {"g1": "solar", "l1": "solar", "g2": "solar"}, (
        "a scalar reaches every label as staged, g2 included"
    )


def test_a_category_no_label_has_selects_nothing(record):
    """`Link` is in `ctype`'s `one_of`, so on the axis, but no entity is one: a category selecting no label.

    Notes
    -----
    - [categories](https://energy-models.github.io/datarecord/reference/data-model/#categories)
    """
    assert record.dimensions["ctype"].df()["ctype"].tolist() == [
        "Generator",
        "Link",
        "Load",
    ], "the axis of a dim with one_of is its list"
    assert record.schema.categorizing("entity") == ("ctype",)
    assert record.flags(ctype="Link") == {}, "a category no label has flags nothing"
    signs = {
        c: record.schema.default_for("entity.sign", ctype=c)
        for c in ("Generator", "Link", "Load")
    }
    assert signs == {"Generator": 1.0, "Link": 1.0, "Load": -1.0}, (
        "default_by applies per category of `one_of`"
    )

    staged = WorkingRecord(record)
    staged.set("p_set", 2.0, ctype="Link")
    assert _rows(staged.attributes["p_set"]) == _rows(record.attributes["p_set"]), (
        "selecting a category no label has stages nothing"
    )


def test_set_writes_a_property_on_the_labels_a_category_selects(record):
    staged = WorkingRecord(record)
    staged.set("entity.carrier", "solar", ctype="Generator")
    rows = _rows(staged.properties["entity"])
    assert rows["g1"]["carrier"] == "solar"
    assert rows["l1"]["carrier"] is None, "the load is not selected"


def test_a_property_keyword_matches_a_label_by_its_stored_value(record):
    staged = WorkingRecord(record)
    staged.set("p_set", 2.0, carrier="wind")
    staged.set("p_set", 3.0, control="PQ")
    rows = staged.attributes["p_set"].to_arrow_table().to_pylist()
    values = {r["entity"]: r["value"] for r in rows}
    assert values == {"g1": 2.0, "l1": 1.0}, (
        "carrier is stored on g1 alone; control's default PQ is stored nowhere, "
        "so it selects no label and stages nothing"
    )


@pytest.mark.parametrize("ctype", ["Generator", ["Generator"]])
def test_a_sequence_aligns_to_its_list_keyword_at_the_selected_labels(revision, ctype):
    staged = WorkingRecord(revision.record)
    staged.add("entity", ["g2"], ctype="Generator")
    staged.add("snapshot", [0, 1])
    staged.set("p_max_pu", [0.1, 0.2], snapshot=[0, 1], ctype=ctype)
    rows = staged.attributes["p_max_pu"].to_arrow_table().to_pylist()
    values = {(r["entity"], r["snapshot"]): r["value"] for r in rows}
    assert values == {
        ("g1", 0): 0.1,
        ("g1", 1): 0.2,
        ("g2", 0): 0.1,
        ("g2", 1): 0.2,
    }, "the sequence follows snapshot, and every selected generator takes it"


@pytest.mark.parametrize(
    "labels",
    [
        {"ctype": "Generator"},
        {"snapshot": [0, 1], "entity": ["g1", "l1"]},
    ],
)
def test_a_sequence_refuses_no_or_several_list_keywords(record, labels):
    staged = WorkingRecord(record)
    staged.add("snapshot", [0, 1])
    with pytest.raises(ValueError, match="aligns to exactly one list keyword"):
        staged.set("p_max_pu", [0.1, 0.2], **labels)


def test_a_sequence_refusal_points_a_property_keyword_to_its_dimension(record):
    staged = WorkingRecord(record)
    with pytest.raises(
        ValueError,
        match=r"given none; `ctype` selects `entity` labels in no fixed order, so "
        r"give them as `entity=\[\.\.\.\]` to pair each value with one",
    ):
        staged.set("p_max_pu", [0.5], ctype="Generator")


def test_a_sequence_refusal_names_a_list_narrowing_the_selected_tuples(record):
    staged = WorkingRecord(record)
    with pytest.raises(
        ValueError,
        match=r"given none; \['entity'\] narrow the tuples of \['connection'\]",
    ):
        staged.set("efficiency", [0.1, 0.2], entity=["g1", "l1"], role="bus")


def test_set_of_a_category_re_categorizes_labels_and_flags(revision):
    staged = WorkingRecord(revision.record)
    staged.set("entity.ctype", "Load", entity="g1")
    record = revision.store.commit(staged).record
    types = {e: r["ctype"] for e, r in _rows(record.properties["entity"]).items()}
    assert types == {"g1": "Load", "l1": "Load"}, "g1 is a load now"
    assert set(record.flags(ctype="Generator")) == set(), "no generator is left"
    assert set(record.flags(ctype="Load")) == {"p_max_pu", "p_set", "efficiency"}, (
        "g1 keeps the p_max_pu row set on it as a generator"
    )


def test_a_name_shared_by_attribute_property_and_dim_reaches_its_own(record):
    staged = WorkingRecord(record)
    staged.set("x", 0.3, entity="l1")
    staged.set("bus.x", 10.2, bus="b0")
    staged.set("efficiency", 0.7, entity="l1", bus="b0")
    rows = staged.attributes["x"].to_arrow_table().to_pylist()
    assert [(r["entity"], r["value"]) for r in rows] == [("l1", 0.3)]
    bus = staged.properties["bus"].to_arrow_table().to_pylist()
    assert bus == [{"bus": "b0", "x": 10.2}], "`bus.x` is a column of the bus axis"
    efficiency = staged.attributes["efficiency"].to_arrow_table().to_pylist()
    assert [r["value"] for r in efficiency] == [0.7], (
        "`bus=` is the connection's field, not `entity.bus`"
    )


@pytest.mark.parametrize(
    ("args", "kwargs", "error", "match"),
    [
        (("carrier", "solar"), {}, KeyError, "did you mean `entity.carrier`"),
        (("p_set", 2.0), {"entity.carrier": "wind"}, ValueError, "a keyword is bare"),
    ],
    ids=["plain-property", "dotted-keyword"],
)
def test_set_names_a_property_dotted_and_selects_by_it_bare(
    record, args, kwargs, error, match
):
    """A plain name is no property, and a keyword never dotted.

    Notes
    -----
    - [set](https://energy-models.github.io/datarecord/reference/editing/#set)
    """
    with pytest.raises(error, match=match):
        WorkingRecord(record).set(*args, **kwargs)
