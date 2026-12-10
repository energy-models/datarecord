# SPDX-FileCopyrightText: datarecord contributors
#
# SPDX-License-Identifier: MIT

"""A record as a mathspec fragment, and its data as the tables a spec reads."""

from dataclasses import dataclass

import mathspec
import pyarrow as pa
import pytest
from mathspec.errors import LanguageError

from datarecord.mutable import WorkingRecord
from datarecord.protocols import Flags
from datarecord.schema.schema import Schema
from datarecord.schema.specs import AttributeSpec, Dimension, PropertySpec
from datarecord.tools.mathspec import fragment, tables, widened
from tests.fixtures import empty_root


@pytest.fixture(scope="module")
def flat_schema():
    """Entities of two types, attached to buses at numbered ports."""
    return Schema(
        dimensions={
            "scenario": Dimension(dtype="str"),
            "snapshot": Dimension(dtype="int"),
            "entity": Dimension(dtype="str"),
            "ctype": Dimension(one_of=["Generator", "Store"]),
            "bus": Dimension(dtype="str"),
            "port": Dimension(dtype="int"),
            "connection": Dimension(over=["entity", "port"]),
        },
        properties={
            "entity": {
                "ctype": PropertySpec(one_of="ctype"),
                "sign": PropertySpec(
                    dtype="float",
                    default=1.0,
                    default_by={"entity.ctype": {"Store": -1.0}},
                ),
            },
            "connection": {"bus": PropertySpec(one_of="bus")},
        },
        attributes={
            "p_min_pu": AttributeSpec(
                dtype="float",
                dims={"scenario", "snapshot", "entity"},
                default=0.0,
                default_by={"entity.ctype": {"Store": -1.0}},
            ),
            "p_nom": AttributeSpec(dtype="float", dims={"scenario", "entity"}),
            "efficiency": AttributeSpec(
                dtype="float",
                dims={"snapshot", "connection"},
                default=1.0,
                breakpoints=True,
            ),
        },
        partial=frozenset({"entity", "connection", "scenario"}),
    )


@pytest.fixture(scope="module")
def record(module_store, flat_schema):
    """A generator `g` and a store `s` on bus `a`, two snapshots, two scenarios."""
    revision = empty_root(module_store, flat_schema).commit()
    staged = WorkingRecord(revision.record)
    staged.add("scenario", ["low", "high"])
    staged.add("snapshot", [0, 1])
    staged.add("bus", ["a"])
    staged.add("port", [0, 1])
    staged.add("entity", ["g", "s"], ctype=["Generator", "Store"])
    staged.add("connection", [{"entity": "g", "port": 0}, {"entity": "s", "port": 0}])
    staged.set("connection.bus", "a")
    staged.set("p_nom", 5.0, entity="g")
    staged.set("p_nom", 7.0, entity="g", scenario="high")
    staged.set("p_min_pu", 0.25, entity="g")
    staged.set("efficiency", 0.95, entity="g", port=0)
    return staged


@dataclass(frozen=True)
class Curved:
    """`record` with a curve of `s`'s efficiency at snapshot 0, which `set` cannot stage."""

    record: WorkingRecord

    def __getattr__(self, name: str):
        return getattr(self.record, name)

    @property
    def attributes(self) -> dict:
        held = self.record.attributes["efficiency"]
        curve = self.record.con.sql(
            "SELECT 0::BIGINT AS snapshot, "
            "{'entity': 's', 'port': 0}::STRUCT(entity VARCHAR, port BIGINT) AS connection, "
            "'efficiency' AS attribute, x AS breakpoint, y AS value "
            "FROM (VALUES (0.0, 0.9), (10.0, 0.8)) t(x, y)"
        ).project(*held.columns)
        return {**self.record.attributes, "efficiency": held.union(curve)}

    def flags(self) -> dict:
        flags = self.record.flags()
        held = flags["efficiency"]
        return {
            **flags,
            "efficiency": Flags(held.varies, held.broadcast, breakpoints=True),
        }


SPEC = {
    "given": {"parameters": {"p_nom": {"dims": ["scenario", "entity"]}}},
    "dimensions": {"scenario": {}, "entity": {}},
    "variables": {"x": {"dims": ["scenario", "entity"], "bounds": {"upper": "p_nom"}}},
}


def test_fragment_declares_dims_relations_and_parameters(flat_schema):
    declared = fragment(flat_schema)
    assert declared["dimensions"]["connection"] == {"over": ["entity", "port"]}
    assert declared["dimensions"]["breakpoint"] == {"dtype": "int", "ordered": True}
    assert declared["relations"]["connection_bus"]["key"] == "connection"
    assert declared["parameters"]["p_min_pu"]["missing"] == {
        "by": "entity_ctype[ctype]",
        "fill": {"Store": -1.0},
        "otherwise": 0.0,
    }, "a default_by is a reading per category"
    assert declared["parameters"]["p_nom"]["missing"] == "absent", (
        "no default is no row"
    )
    assert set(declared["parameters"]["efficiency_curve"]["dims"]) == {
        "snapshot",
        "connection",
        "breakpoint",
    }
    assert set(mathspec.to_spec(declared).program.parameters) >= {
        "entity_sign",
        "p_nom",
    }


def test_fragment_keeps_only_the_names_asked(flat_schema):
    declared = fragment(flat_schema, ["p_nom"])
    assert set(declared["parameters"]) == {"p_nom"}
    assert declared["relations"] == {}
    assert set(fragment(flat_schema, ["p_min_pu"])["relations"]) == {"entity_ctype"}, (
        "with the relation its default_by reads"
    )


def test_merge_folds_a_reading_the_record_holds(flat_schema):
    merged = mathspec.merge([fragment(flat_schema, ["p_nom"]), SPEC])
    assert not merged.program.given.parameters
    assert merged.program.parameters["p_nom"].missing == "absent"


@pytest.mark.parametrize(
    "drift",
    [
        {"given": {"parameters": {"p_nom": {"dims": ["entity"]}}}},
        {
            "given": {
                "parameters": {
                    "p_nom": {"dims": ["scenario", "entity"], "dtype": "int"}
                }
            }
        },
        {"dimensions": {"scenario": {"dtype": "int"}}},
    ],
    ids=["fewer-dims", "dtype", "dimension-dtype"],
)
def test_merge_refuses_a_spec_that_drifts_from_the_record(flat_schema, drift):
    spec = {**SPEC, **drift}
    if "dimensions" in drift:
        spec["dimensions"] = {**SPEC["dimensions"], **drift["dimensions"]}
    if "given" in drift:
        dims = drift["given"]["parameters"]["p_nom"]["dims"]
        spec["variables"] = {"x": {"dims": dims, "bounds": {"upper": "p_nom"}}}
    with pytest.raises(LanguageError, match="p_nom|scenario"):
        mathspec.merge([fragment(flat_schema, ["p_nom"]), spec])


def _rows(table: pa.Table, *dims: str) -> dict:
    df = table.to_pydict()
    name = table.column_names[-1]
    return {tuple(df[d][i] for d in dims): df[name][i] for i in range(table.num_rows)}


@pytest.fixture(scope="module")
def read(record, flat_schema):
    return tables(Curved(record), mathspec.to_spec(fragment(flat_schema)).program)


def test_tables_are_arrow(read):
    assert all(isinstance(t, pa.Table) for t in read.values())
    assert read["connection"].column_names == ["entity", "port"], (
        "members replace the dim"
    )
    assert read["ctype"].schema.field("ctype").type == pa.string(), (
        "an enum reads as text"
    )


def test_tables_settle_null_labels(read):
    assert _rows(read["p_nom"], "scenario", "entity") == {
        ("low", "g"): 5.0,
        ("high", "g"): 7.0,
    }


def test_tables_hold_stored_rows_only(read):
    rows = _rows(read["p_min_pu"], "scenario", "snapshot", "entity")
    assert set(rows.values()) == {0.25} and len(rows) == 4, "no default is filled"
    assert _rows(read["entity_sign"], "entity") == {}


def test_tables_leave_out_a_row_without_a_value(module_store, flat_schema):
    staged = WorkingRecord(empty_root(module_store, flat_schema).commit().record)
    staged.add("scenario", ["base"])
    staged.add("entity", ["g", "s"], ctype=["Generator", "Store"])
    staged.set("p_nom", 5.0, entity="g")
    staged.set("p_nom", float("nan"), entity="s")
    read = tables(staged, mathspec.to_spec(fragment(flat_schema, ["p_nom"])).program)
    assert _rows(read["p_nom"], "scenario", "entity") == {("base", "g"): 5.0}


def test_the_engine_fills_a_default_by_category(record, flat_schema, read):
    linopy = pytest.importorskip("linopy")
    spec = {
        "given": {
            "parameters": {"p_min_pu": {"dims": ["scenario", "snapshot", "entity"]}}
        },
        "dimensions": {"scenario": {}, "snapshot": {"dtype": "int"}, "entity": {}},
        "variables": {
            "x": {
                "dims": ["scenario", "snapshot", "entity"],
                "bounds": {"lower": "p_min_pu", "upper": 1},
            }
        },
    }
    merged = mathspec.merge([fragment(flat_schema, ["p_min_pu"]), spec])
    model = linopy.Model.from_spec(merged, tables(record, merged.program))
    lower = model.variables["x"].lower.isel(scenario=0, snapshot=0)
    assert lower.to_series().to_dict() == {"g": 0.25, "s": -1.0}


def test_tables_split_off_a_curve(read):
    assert _rows(read["efficiency"], "snapshot", "entity", "port") == {
        (0, "g", 0): 0.95,
        (1, "g", 0): 0.95,
    }
    assert _rows(
        read["efficiency_curve"], "snapshot", "entity", "port", "breakpoint"
    ) == {
        (0, "s", 0, 0): 0.9,
        (0, "s", 0, 1): 0.8,
    }
    assert _rows(read["efficiency_breakpoint"], "entity", "breakpoint") == {
        ("s", 0): 0.0,
        ("s", 1): 10.0,
    }
    assert read["breakpoint"].column("breakpoint").to_pylist() == [0, 1]


RESULTS = {
    "given": SPEC["given"],
    "dimensions": {"scenario": {}, "entity": {}, "committable": {"dtype": "str"}},
    "relations": {
        "committable_entity": {
            "key": "committable",
            "values": "entity",
            "missing": "absent",
        }
    },
    "variables": {
        "x": {"dims": ["scenario", "entity"]},
        "status": {"dims": ["scenario", "committable"], "domain": "binary"},
    },
    "constraints": {
        "x_upper": {"dims": ["scenario", "entity"], "expression": "x <= p_nom"}
    },
}


def test_widened_holds_what_a_program_adds(module_store, record, tmp_path):
    program = mathspec.to_spec(RESULTS).program
    uri = str(tmp_path / "widened")
    written = WorkingRecord(module_store.workspace.write(widened(record, program), uri))
    schema = written.schema
    assert schema.dimensions["committable"].dtype == "str"
    assert schema.properties["committable"]["entity"].one_of == "entity"
    assert {n: set(schema.dimensions_of(n)) for n in ("x", "status", "x_upper")} == {
        "x": {"scenario", "entity"},
        "status": {"scenario", "committable"},
        "x_upper": {"scenario", "entity"},
    }
    held = ("scenario", "entity", "value")
    assert set(written.attributes["p_nom"].project(*held).fetchall()) == set(
        record.attributes["p_nom"].project(*held).fetchall()
    )


def test_widened_leaves_breakpoint_to_the_record(record):
    """A spec that reads a curve declares `breakpoint`, a column datarecord writes itself and a schema may not declare."""
    curved = {**RESULTS, "dimensions": {**RESULTS["dimensions"], "breakpoint": {}}}
    schema = widened(record, mathspec.to_spec(curved).program).schema
    assert "breakpoint" not in schema.dimensions
    assert "committable" in schema.dimensions


def test_widened_refuses_to_replace_an_attribute_that_holds_rows(record):
    spec = {
        **RESULTS,
        "given": {},
        "variables": {"p_nom": {"dims": ["scenario", "entity"]}},
    }
    spec.pop("constraints")
    with pytest.raises(ValueError, match="p_nom"):
        widened(record, mathspec.to_spec(spec).program)
