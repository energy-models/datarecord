# SPDX-FileCopyrightText: datarecord contributors
#
# SPDX-License-Identifier: MIT

"""The typed schema: declarations, derived dim sets, validation, versioning.

Notes
-----
- [the schema](https://energy-models.github.io/datarecord/reference/schema/)
"""

import json
import math
from datetime import timedelta
from typing import Any

import numpy as np
import pytest
from duckdb import sqltypes
from duckdb.sqltypes import DuckDBPyType
from pydantic import ValidationError

from datarecord.schema.schema import Schema, flag_type
from datarecord.schema.specs import AttributeSpec, Dimension, PropertySpec
from tests.fixtures import schema as pypsa_schema


def _schema(**overrides) -> Schema:
    """A schema shaped like a stochastic multi-period record."""
    kwargs: dict[str, Any] = {
        "dimensions": {
            "entity": Dimension(dtype="str"),
            "bus": Dimension(dtype="str"),
            "period": Dimension(dtype="int"),
            "timestep": Dimension(dtype="datetime"),
            "scenario": Dimension(dtype="str"),
            "ctype": Dimension(one_of=["Generator", "Link"]),
            "connection": Dimension(over={"entity": "entity", "bus": "bus"}),
        },
        "properties": {"entity": {"ctype": PropertySpec(one_of="ctype")}},
        "attributes": {
            "p_nom": AttributeSpec(dtype="float", dims={"entity"}),
            "p_max_pu": AttributeSpec(
                dtype="float", dims={"entity", "scenario", "timestep"}
            ),
            "marginal_cost": AttributeSpec(
                dtype="float", dims={"entity", "scenario"}, breakpoints=True
            ),
            "carrier": AttributeSpec(dtype="str", dims={"entity"}),
            # A connection attribute says so by naming the multi-dim among its
            # dims, rather than by a field of its own.
            "efficiency": AttributeSpec(
                dtype="float", dims={"connection", "scenario", "timestep"}
            ),
        },
        "partial": frozenset({"entity", "scenario"}),
    }
    kwargs.update(overrides)
    return Schema(**kwargs)


def _listing_dims(**labels: list[str]) -> dict[str, Dimension]:
    """`_schema`'s dims with a dim with `one_of` per keyword."""
    return {
        **_schema().dimensions,
        **{d: Dimension(one_of=ls) for d, ls in labels.items()},
    }


# -- derived dim sets (https://energy-models.github.io/datarecord/reference/layers/#partial) -----------------------------------------------------


def test_ownership_is_derived_not_declared():
    """`owned_per` is `dims` and `partial` together, never a third declaration."""
    s = _schema()
    # Varies over both time axes, but only `scenario` is partial among them -
    # so a patch to one timestep restates that scenario's whole series.
    # `entity` joins it because a layer patches one component's value.
    assert s.owned_per("p_max_pu") == frozenset({"entity", "scenario"})
    assert s.owned_per("marginal_cost") == frozenset({"entity", "scenario"})
    # Not addressed by scenario: one value per component, owned once across
    # every axis it does not vary over.
    assert s.owned_per("p_nom") == frozenset({"entity"})
    assert s.owned_per("carrier") == frozenset({"entity"})


def _periods(partial: set[str], dims: set[str]) -> Schema:
    return Schema(
        dimensions={
            "entity": Dimension(dtype="str"),
            "bus": Dimension(dtype="str"),
            "period": Dimension(dtype="int"),
            "timestep": Dimension(dtype="int"),
            "snapshot": Dimension(over=["period", "timestep"]),
            "stage": Dimension(over={"period": "period", "bus": "bus"}),
        },
        attributes={"p": AttributeSpec(dtype="float", dims=dims)},
        partial=partial,
    )


@pytest.mark.parametrize(
    ("partial", "owned"),
    [
        ({"entity", "period"}, {"entity", "period"}),
        ({"entity"}, {"entity"}),
        ({"entity", "period", "snapshot"}, {"entity", "snapshot"}),
    ],
    ids=["through-the-field", "field-not-partial", "multi-dimension-partial"],
)
def test_a_partial_dimension_owns_through_a_field(partial, owned):
    """A `partial` dimension owns an attribute over a multi-dimension outside `partial` that has a field over it."""
    s = _periods(partial, {"entity", "snapshot"})
    assert s.owned_per("p") == frozenset(owned)


def test_two_multi_dimensions_with_one_plain_partial_field_are_refused():
    """A row over two multi-dimensions with the plain field `period` has no one label of `period`."""
    with pytest.raises(
        ValidationError, match="each have the plain field 'period', a dimension in"
    ):
        _periods({"entity", "period"}, {"entity", "snapshot", "stage"})
    assert _periods(
        {"entity", "period", "stage"}, {"entity", "snapshot", "stage"}
    ).owned_per("p") == frozenset({"entity", "period", "stage"}), (
        "`stage` in `partial` leaves `snapshot` the one with the plain field `period`"
    )


@pytest.mark.parametrize(
    ("over", "owned"),
    [
        ({"bus0": "bus", "bus1": "bus"}, {"entity"}),
        ({"node": "bus"}, {"entity"}),
        ({"bus": "bus", "bus1": "bus"}, {"entity", "bus"}),
    ],
    ids=["two-aliased-fields", "one-aliased-field", "a-plain-and-an-aliased-field"],
)
def test_only_a_plain_field_owns(over, owned):
    """`bus` in `partial` owns `s` through a field named `bus`, however many fields draw on it."""
    s = Schema(
        dimensions={
            "entity": Dimension(dtype="str"),
            "bus": Dimension(dtype="str"),
            "branch": Dimension(over=over),
        },
        attributes={"s": AttributeSpec(dtype="float", dims={"entity", "branch"})},
        partial={"entity", "bus"},
    )
    assert s.owned_per("s") == frozenset(owned)


def test_partial_dimensions_is_the_union_over_attributes():
    """The owner map's index is one fixed tuple, so an unowned dim is NULL rather than absent."""
    s = _schema()
    assert s.partial_dimensions == ("entity", "scenario"), "only what `partial` lists"

    wider = _schema(partial=frozenset({"entity", "scenario", "timestep", "connection"}))
    assert wider.partial_dimensions == (
        "entity",
        "timestep",
        "scenario",
        "connection",
    ), "a `partial` dim joins the index"

    dims = {
        "entity": Dimension(dtype="str"),
        "scenario": Dimension(dtype="str"),
    }
    unlisted = Schema(dimensions=dims, partial=frozenset({"scenario"}))
    assert unlisted.partial_dimensions == ("scenario",), (
        "no dim is in the index by name: `entity`, outside `partial`, is not in it"
    )


# -- addressing (https://energy-models.github.io/datarecord/reference/format/#where-a-value-lives) ------------------------------------


@pytest.mark.parametrize(
    ("attribute", "addresses"),
    [("efficiency", True), ("weighting", False)],
    ids=["over-a-multi-dim-drawing-on-it", "over-another-dim"],
)
def test_an_attribute_addresses_entity_through_its_dims_or_a_multi_dim(
    attribute, addresses
):
    """`efficiency` is over `connection`, whose fields include `entity`."""
    s = _schema(
        attributes={
            **_schema().attributes,
            "weighting": AttributeSpec(dtype="float", dims={"timestep"}),
        }
    )
    assert s.addresses(attribute, "entity") is addresses


@pytest.mark.parametrize(
    "lookup",
    [
        lambda s: s.multi_dimensions_of("absent"),
        lambda s: s.dimensions_of("absent"),
        lambda s: s.addresses("absent", "entity"),
    ],
    ids=["multi_dimensions_of", "dimensions_of", "addresses"],
)
def test_a_per_attribute_lookup_refuses_an_undeclared_attribute(lookup):
    with pytest.raises(KeyError, match="the schema declares no attribute 'absent'"):
        lookup(_schema())


def _with_entity_property(name: str, spec: PropertySpec) -> dict:
    """`_schema`'s properties with `name` added to `entity`'s."""
    return {"entity": {**_schema().properties["entity"], name: spec}}


def test_the_section_decides_where_a_value_lives():
    """An attribute is long rows whatever its `dims`; a property is a column of its subject's axis.

    Notes
    -----
    - [AttributeSpec](https://energy-models.github.io/datarecord/reference/schema/#attributes)
    """
    s = _schema()
    assert s.long_columns_for("p_nom") == ("entity", "attribute", "breakpoint", "value")
    assert s.column_type("p_nom") is None, "a single-dim attribute is no axis column"
    assert s.column_type("ctype", "entity") == DuckDBPyType("ENUM('Generator', 'Link')")
    assert s.column_type("ctype", "entity") == s.column_type("ctype"), (
        "a property that refers to a dim takes its type"
    )
    assert s.categorizing("entity") == ("ctype",)
    assert "ctype" not in s.partial_dimensions


def test_a_multi_dim_may_have_properties_and_categories():
    """A column of `dimensions/<multi-dim>.parquet`, typed and categorizing like a dim's property."""
    s = _schema(
        dimensions=_listing_dims(role=["in", "out"]),
        properties={
            **_schema().properties,
            "connection": {"role": PropertySpec(one_of="role")},
        },
        partial=frozenset({"entity", "scenario", "connection"}),
    )
    assert s.resolve("connection.role") == (
        "connection",
        s.properties["connection"]["role"],
    )
    assert s.column_type("role", "connection") == DuckDBPyType("ENUM('in', 'out')")
    assert s.categorizing("connection") == ("role",), (
        "a multi-dim in `partial` is categorized as a dim is"
    )


def test_a_default_by_keyed_by_a_multi_dims_category_loads():
    """`connection.role` keys a default of an attribute over `connection` and of a property of it."""
    s = _schema(
        dimensions=_listing_dims(role=["in", "out"]),
        properties={
            **_schema().properties,
            "connection": {
                "role": PropertySpec(one_of="role"),
                "loss": PropertySpec(
                    dtype="float",
                    default=0.0,
                    default_by={"connection.role": {"in": 0.1}},
                ),
            },
        },
        attributes={
            **_schema().attributes,
            "efficiency": AttributeSpec(
                dtype="float",
                dims={"connection"},
                default=1.0,
                default_by={"connection.role": {"out": 0.9}},
            ),
        },
        partial=frozenset({"entity", "scenario", "connection"}),
    )
    assert [s.default_for("efficiency", role=r) for r in ("in", "out")] == [1.0, 0.9]
    assert [s.default_for("connection.loss", role=r) for r in ("in", "out")] == [
        0.1,
        0.0,
    ]


def test_a_dim_with_one_of_carries_no_property():
    """Its axis is the schema's list, with no axis file to hold a column."""
    with pytest.raises(ValidationError, match=r"declared on \['ctype'\], which list"):
        _schema(
            properties={
                **_schema().properties,
                "ctype": {"label": PropertySpec(dtype="str")},
            }
        )


def test_a_field_is_addressed_as_a_property_is():
    """`connection.bus` resolves to the dim the field draws on, and carries no default.

    Notes
    -----
    - [fields](https://energy-models.github.io/datarecord/reference/data-model/#multi-dimensions)
    """
    s = _schema()
    assert s.resolve("connection.bus") == ("connection", s.dimensions["bus"])
    assert s.column_type("connection") == DuckDBPyType(
        "STRUCT(entity VARCHAR, bus VARCHAR)"
    ), "a multi-dim's column is the struct of its fields"
    with pytest.raises(KeyError, match="is a field"):
        s.default_for("connection.bus")
    with pytest.raises(KeyError, match="declares no property 'connection.port'"):
        s.resolve("connection.port")


@pytest.mark.parametrize(
    ("dimensions", "match"),
    [
        pytest.param(
            {"bus": {"dtype": "str"}, "c": {"over": ["bus"], "dtype": "str"}},
            r"takes no \['dtype'\]",
            id="over-beside-dtype",
        ),
        pytest.param(
            {"bus": {"dtype": "str"}, "c": {"over": ["bus"], "one_of": ["a"]}},
            r"takes no \['one_of'\]",
            id="over-beside-one_of",
        ),
        pytest.param(
            {"bus": {}, "c": {"over": ["bus"]}, "d": {"over": ["bus", "c"]}},
            "is over the multi-dimensions",
            id="over-a-multi-dim",
        ),
        pytest.param(
            {"bus": {}, "c": {"over": ["nope"]}},
            "over undeclared dimensions",
            id="over-an-undeclared-dim",
        ),
    ],
)
def test_a_multi_dim_draws_on_dims(dimensions, match):
    """`over` is a multi-dim's whole declaration, each field on a dim that is no multi-dim."""
    with pytest.raises(ValidationError, match=match):
        Schema.model_validate({"dimensions": dimensions})


def test_a_property_refers_to_no_multi_dim():
    """A property's value is a label of a dim that is no multi-dim."""
    with pytest.raises(
        ValidationError, match="refers to the multi-dimension 'connection'"
    ):
        _schema(properties={"entity": {"port": PropertySpec(one_of="connection")}})


def test_a_property_taking_one_of_labels_categorizes_only_a_partial_dim():
    """No flag: `one_of` and `partial` decide; a `str` property or one over a dim listing no labels never.

    Notes
    -----
    - [categories](https://energy-models.github.io/datarecord/reference/data-model/#categories)
    """
    s = _schema(
        dimensions=_listing_dims(carrier_kind=["wind", "solar"], era=["old", "new"]),
        properties={
            "entity": {
                **_schema().properties["entity"],
                "carrier_kind": PropertySpec(one_of="carrier_kind"),
                "label": PropertySpec(dtype="str"),
                "home": PropertySpec(one_of="bus"),
            },
            "period": {"era": PropertySpec(one_of="era")},
        },
    )
    assert s.categorizing("entity") == ("ctype", "carrier_kind"), (
        "every property referring to a dim that lists them, in declaration order"
    )
    assert s.categorizing("period") == (), "`period` is not partial"
    assert s.categorizing("scenario") == (), "no properties"


@pytest.mark.parametrize(
    ("build", "match"),
    [
        pytest.param(
            lambda: _schema(
                properties=_with_entity_property("entity", PropertySpec(dtype="str"))
            ),
            "named like its column 'entity'",
            id="its-dims-name",
        ),
        pytest.param(
            lambda: _schema(
                properties=_with_entity_property("a.b", PropertySpec(dtype="float"))
            ),
            "is not a name",
            id="a-dotted-name",
        ),
        pytest.param(
            lambda: Schema(
                dimensions={
                    "bus": Dimension(dtype="str"),
                    "corridor": Dimension(over={"from": "bus", "to": "bus"}),
                },
                properties={"corridor": {"from": PropertySpec(dtype="str")}},
            ),
            "share their names with its fields",
            id="a-multi-dim-fields-name",
        ),
        pytest.param(
            lambda: _schema(properties={"nope": {"kind": PropertySpec(dtype="str")}}),
            "undeclared dimensions",
            id="on-an-undeclared-dim",
        ),
    ],
)
def test_a_property_is_one_column_of_a_declared_subject(build, match):
    """A property's column may collide with no other name, and lives on its own subject."""
    with pytest.raises(ValidationError, match=match):
        build()


def _shared() -> Schema:
    """`_schema` with names its sections share: `p_nom`, `x`, `bus` and `carrier`."""
    return _schema(
        properties={
            "entity": {
                **_schema().properties["entity"],
                "bus": PropertySpec(dtype="str"),
                "x": PropertySpec(dtype="float"),
            },
            "bus": {
                "carrier": PropertySpec(dtype="str"),
                "p_nom": PropertySpec(dtype="int"),
                "x": PropertySpec(dtype="float"),
            },
        }
    )


@pytest.mark.parametrize(
    ("name", "subject", "dtype"),
    [
        ("p_nom", None, "float"),
        ("bus.p_nom", "bus", "int"),
    ],
)
def test_resolve_reads_a_property_dotted_and_a_plain_name_as_an_attribute(
    name, subject, dtype
):
    """A property shares its name with an attribute, a dim or another subject's property.

    Notes
    -----
    - [properties](https://energy-models.github.io/datarecord/reference/data-model/#properties)
    """
    resolved = _shared().resolve(name)
    spec = resolved[1] if isinstance(resolved, tuple) else resolved
    assert (resolved[0] if isinstance(resolved, tuple) else None) == subject
    assert spec.dtype == dtype


@pytest.mark.parametrize(
    ("name", "match"),
    [
        ("x", "did you mean `bus.x` or `entity.x`"),
        ("nope", "no attribute 'nope'\"$"),
        ("bus.nope", "no property 'bus.nope'"),
    ],
)
def test_resolve_refuses_an_unknown_name_suggesting_dotted_properties(name, match):
    with pytest.raises(KeyError, match=match):
        _shared().resolve(name)


def test_a_record_may_declare_no_category_at_all():
    """Categories are optional: with none, no keyword selects labels of a dim.

    A tool needing them requires the property in the schema it builds, which
    is where that requirement belongs.
    """
    s = Schema(
        dimensions={
            "entity": Dimension(dtype="str"),
            "timestep": Dimension(dtype="datetime"),
        },
        attributes={
            "p_nom": AttributeSpec(dtype="float", dims={"entity"}),
            "weighting": AttributeSpec(dtype="float", dims={"timestep"}),
        },
        partial=frozenset(),
    )
    assert s.categorizing("entity") == (), "no vocabulary declared"
    with pytest.raises(ValueError, match="do not categorize 'entity'"):
        s.require_categorizing("entity", ["ctype"])


# -- defaults by label -------------------------------------------------------


def test_default_for_reads_a_labels_default_over_the_plain_one():
    s = _schema(
        attributes={
            **_schema().attributes,
            "sign": AttributeSpec(
                dtype="float",
                dims={"entity"},
                default=1.0,
                default_by={"entity.ctype": {"Link": -1.0}},
            ),
        }
    )
    assert s.default_for("sign", ctype="Link") == -1.0
    assert s.default_for("sign", ctype="Generator") == 1.0, (
        "no entry, so the plain default"
    )
    assert s.default_for("sign") == 1.0
    assert s.default_for("entity.ctype") is None, "a property has one too"
    with pytest.raises(KeyError):
        s.default_for("nope")

    plain = _schema(
        properties={
            "entity": {"ctype": PropertySpec(one_of="ctype", default="Generator")}
        }
    )
    assert plain.default_for("entity.ctype") == "Generator", (
        "a categorizing property may have a plain default"
    )


def _with_x(spec: AttributeSpec, base=_schema) -> Schema:
    """`base()` with `spec` declared as attribute `x`."""
    return base(attributes={**base().attributes, "x": spec})


@pytest.mark.parametrize(
    ("build", "match"),
    [
        pytest.param(
            lambda: _with_x(
                AttributeSpec(
                    dtype="float",
                    dims={"entity"},
                    default_by={"kind": {"Link": 1.0}},
                )
            ),
            "which is no property",
            id="no-property",
        ),
        pytest.param(
            lambda: _with_x(
                AttributeSpec(
                    dtype="float",
                    dims={"entity"},
                    default_by={"entity.ctype": {"Store": 1.0}},
                )
            ),
            "not categories of 'entity.ctype'",
            id="an-unknown-category",
        ),
        pytest.param(
            lambda: _with_x(
                AttributeSpec(
                    dtype="float",
                    dims={"timestep"},
                    default_by={"entity.ctype": {"Link": 1.0}},
                )
            ),
            "does not reach its dimension 'entity'",
            id="a-dim-out-of-reach",
        ),
        pytest.param(
            lambda: _schema(
                properties={
                    "entity": {
                        "ctype": PropertySpec(
                            one_of="ctype",
                            default="Generator",
                            default_by={"entity.ctype": {"Link": "Generator"}},
                        )
                    }
                }
            ),
            "circular",
            id="a-categorizing-property-by-a-category",
        ),
        pytest.param(
            lambda: _with_x(
                AttributeSpec(
                    dtype="float",
                    dims={"entity"},
                    default_by={"entity.kind": {"wind": 1.0}},
                ),
                base=lambda **kw: _schema(
                    properties=_with_entity_property("kind", PropertySpec(dtype="str")),
                    **kw,
                ),
            ),
            "refers to no dimension",
            id="a-string-property",
        ),
        pytest.param(
            lambda: _with_x(
                AttributeSpec(
                    dtype="float",
                    dims={"period"},
                    default_by={"period.era": {"old": 1.0}},
                ),
                base=lambda **kw: _schema(
                    dimensions=_listing_dims(era=["old", "new"]),
                    properties={
                        **_schema().properties,
                        "period": {"era": PropertySpec(one_of="era")},
                    },
                    **kw,
                ),
            ),
            "`partial` does not list",
            id="a-property-of-a-non-partial-dim",
        ),
        pytest.param(
            lambda: _with_x(
                AttributeSpec(
                    dtype="float",
                    dims={"connection"},
                    default_by={"connection.bus": {"in": 1.0}},
                ),
                base=lambda **kw: _schema(
                    partial=frozenset({"entity", "scenario", "connection"}), **kw
                ),
            ),
            "is a field of the multi-dimension 'connection'",
            id="a-field",
        ),
    ],
)
def test_default_by_is_validated_against_the_categories(build, match):
    with pytest.raises(ValidationError, match=match):
        build()


def _two_subjects(**overrides) -> Schema:
    """`_schema` with `bus` categorized by `bus_type` beside `ctype`."""
    kwargs: dict[str, Any] = {
        "dimensions": _listing_dims(bus_type=["AC", "DC"]),
        "properties": {
            **_schema().properties,
            "bus": {"bus_type": PropertySpec(one_of="bus_type")},
        },
        "attributes": {
            **_schema().attributes,
            "v_nom": AttributeSpec(dtype="float", dims={"bus"}),
            "frequency": AttributeSpec(dtype="float", dims={"bus"}),
        },
        "partial": frozenset({"entity", "bus", "scenario"}),
    }
    kwargs.update(overrides)
    return _schema(**kwargs)


def test_a_category_on_bus_works_like_one_on_entity():
    """A `default_by` keyed by `bus_type` defaults bus attributes alone."""
    s = _two_subjects(
        attributes={
            **_two_subjects().attributes,
            "frequency": AttributeSpec(
                dtype="float",
                dims={"bus"},
                default=0.0,
                default_by={"bus.bus_type": {"AC": 50.0}},
            ),
        }
    )
    assert s.default_for("frequency", bus_type="AC") == 50.0
    assert s.default_for("frequency", bus_type="DC") == 0.0
    assert s.categorizing("bus") == ("bus_type",)
    assert s.categorizing("entity") == ("ctype",)
    assert not s.addresses("frequency", "entity"), "a bus attribute reaches no entity"


def test_default_by_takes_the_first_key_listing_a_category():
    """Several keys may default one value; declaration order decides between them."""
    loss = AttributeSpec(
        dtype="float",
        dims={"connection"},
        default=1.0,
        default_by={"bus.bus_type": {"DC": 0.0}, "entity.ctype": {"Link": 0.5}},
    )
    s = _two_subjects(attributes={**_two_subjects().attributes, "loss": loss})
    assert s.default_for("loss", bus_type="DC", ctype="Link") == 0.0, (
        "`bus_type` is declared first"
    )
    assert s.default_for("loss", bus_type="AC", ctype="Link") == 0.5, (
        "`bus_type` lists no AC, so `ctype` decides"
    )
    assert s.default_for("loss", bus_type="AC", ctype="Generator") == 1.0
    back = Schema.model_validate_json(s.model_dump_json())
    assert list(back.attributes["loss"].default_by) == [
        "bus.bus_type",
        "entity.ctype",
    ], "the order survives `manifest.json`"


@pytest.mark.parametrize(
    ("build", "match"),
    [
        pytest.param(
            lambda: Schema(
                dimensions={"scenario": Dimension(dtype="str")},
                attributes={"p": AttributeSpec(dtype="float", dims={"nope"})},
            ),
            "undeclared",
            id="an-attribute-over-an-undeclared-dim",
        ),
    ],
)
def test_a_dim_reference_must_resolve(build, match):
    """An attribute's `dims` name declared dims."""
    with pytest.raises(ValidationError, match=match):
        build()


# -- defaults through the manifest (https://energy-models.github.io/datarecord/reference/schema/#attributes, https://energy-models.github.io/datarecord/reference/schema/#one-schema-per-record) ------------------------------


@pytest.mark.parametrize(
    ("value", "written"),
    [
        (math.inf, "Infinity"),
        (-math.inf, "-Infinity"),
        (math.nan, "NaN"),
        (None, "null"),
    ],
    ids=["inf", "-inf", "nan", "null"],
)
def test_a_default_survives_the_manifest_round_trip(value, written):
    """A non-finite default is written as the bare word `meta` uses and reads back, not as "no default".

    PyPSA declares `inf` defaults (`p_nom_max`), where `null` would turn an
    unbounded capacity into an absent bound.

    Notes
    -----
    - [AttributeSpec](https://energy-models.github.io/datarecord/reference/schema/#attributes)
    - [the record format](https://energy-models.github.io/datarecord/reference/format/#manifestjson)
    """
    schema = Schema(
        dimensions={"scenario": Dimension(dtype="str")},
        attributes={"p_nom_max": AttributeSpec(dtype="float", default=value)},
    )
    raw = schema.model_dump_json()
    assert f'"default":{written}' in raw, "the bare word, no sentinel string"
    back = Schema.model_validate_json(raw)
    assert repr(back.attributes["p_nom_max"].default) == repr(value)


# -- meta (https://energy-models.github.io/datarecord/reference/schema/#meta) --


@pytest.mark.parametrize(
    ("meta", "match"),
    [
        ({"x": (1, 2)}, r"meta\['x'\] is \(1, 2\) of type tuple"),
        ({"x": {"y": timedelta(1)}}, r"meta\['x'\]\['y'\] is .* of type timedelta"),
        (
            {"x": {(2030, 2040): 0.4}},
            r"meta\['x'\] has the key \(2030, 2040\) of type tuple",
        ),
        (
            {"x": {2030: 0.4, "2030": 0.1}},
            r"meta\['x'\] has the key '2030' and another that is also '2030'",
        ),
        ({"x": [{1, 2}]}, r"meta\['x'\]\[0\] is .* of type set"),
        ({"x": np.datetime64(1, "D")}, r"meta\['x'\] is .* of type datetime64"),
    ],
    ids=["tuple", "timedelta", "tuple-key", "colliding-keys", "set", "np.datetime64"],
)
def test_a_schema_meta_value_that_is_no_json_names_its_path(meta, match):
    """Refused at construction by the rule a revision's `meta` follows, not converted at the write.

    Notes
    -----
    - [meta](https://energy-models.github.io/datarecord/reference/schema/#meta)
    """
    with pytest.raises(TypeError, match=match):
        Schema(meta=meta)


@pytest.mark.parametrize(
    ("key", "name"),
    [(2030, "2030"), (1.5, "1.5"), (True, "true"), (None, "null"), (np.int64(7), "7")],
)
def test_a_schema_meta_key_becomes_the_string_json_writes(key, name):
    """Nested too, so a PyPSA-Eur `n.meta` keyed by planning horizon is kept.

    Notes
    -----
    - [meta](https://energy-models.github.io/datarecord/reference/schema/#meta)
    """
    assert Schema(meta={"x": {key: 1}}).meta == {"x": {name: 1}}


# -- versioning (https://energy-models.github.io/datarecord/reference/schema/#compatibility) -------------------------------------------------------


def _restating(**attributes: AttributeSpec) -> Schema:
    """`_schema` with `attributes` added or replaced, every other one unchanged."""
    return _schema(attributes={**_schema().attributes, **attributes})


@pytest.mark.parametrize(
    "new",
    [
        pytest.param(
            _restating(p_min_pu=AttributeSpec(dtype="float", dims={"scenario"})),
            id="adding-an-attribute",
        ),
        pytest.param(
            _restating(
                marginal_cost=AttributeSpec(
                    dtype="float",
                    dims={"entity", "scenario", "timestep"},
                    breakpoints=True,
                )
            ),
            id="widening-dims",
        ),
        pytest.param(
            _schema(partial=frozenset({"entity", "scenario", "timestep"})),
            id="widening-partial",
        ),
        pytest.param(
            _restating(
                p_nom=AttributeSpec(
                    dtype="float",
                    dims={"entity"},
                    unit="kW",
                    description="Rated power.",
                )
            ),
            id="changing-a-unit",
        ),
    ],
)
def test_a_compatible_change(new):
    """Every row the old schema wrote still decodes under the new one.

    A row setting fewer dims reads an unset dim as NULL, which means all; an
    old row is owned at the coarser granularity; and neither `unit` nor
    `description` decides how a row decodes.

    Notes
    -----
    - [versioning](https://energy-models.github.io/datarecord/reference/schema/#compatibility)
    """
    assert new.compatible_with(_schema()) == []


@pytest.mark.parametrize(
    ("old", "new", "reason"),
    [
        pytest.param(
            _schema(),
            _restating(
                p_max_pu=AttributeSpec(dtype="float", dims={"entity", "scenario"})
            ),
            "no longer varies over ['timestep']",
            id="narrowing-dims",
        ),
        pytest.param(
            _schema(),
            _restating(p_nom=AttributeSpec(dtype="int", dims={"entity"})),
            "float -> int",
            id="changing-a-dtype",
        ),
        pytest.param(
            _schema(partial=frozenset({"entity", "scenario", "timestep"})),
            _schema(),
            "no longer `partial`",
            id="removing-from-partial",
        ),
    ],
)
def test_an_incompatible_change(old, new, reason):
    """A row the old schema wrote has no valid reading under the new one.

    Notes
    -----
    - [versioning](https://energy-models.github.io/datarecord/reference/schema/#compatibility)
    """
    reasons = new.compatible_with(old)
    assert any(reason in r for r in reasons), reasons


# -- unit and description (https://energy-models.github.io/datarecord/reference/schema/#unit-and-description) ---------------------------------------------


def test_unit_and_description_are_declared_on_both():
    """An axis may carry them too, not just an attribute.

    Notes
    -----
    - [unit and description](https://energy-models.github.io/datarecord/reference/schema/#unit-and-description)
    """
    s = Schema(
        dimensions={
            "vintage": Dimension(dtype="int", unit="year", description="Build year."),
            "scenario": Dimension(dtype="str", description="One realisation."),
        },
        attributes={
            "p_nom": AttributeSpec(
                dtype="float", unit="MW", description="Nominal power."
            )
        },
    )
    assert s.dimensions["vintage"].unit == "year"
    assert s.attributes["p_nom"].unit == "MW"
    # An axis whose labels are not a quantity declares none.
    assert s.dimensions["scenario"].unit is None
    assert AttributeSpec(dtype="float", unit="").unit == "", (
        '`""` is "genuinely dimensionless", apart from `None`, "undeclared"'
    )


# -- serialisation (https://energy-models.github.io/datarecord/reference/schema/#one-schema-per-record) ----------------------------------------------------


def test_round_trips_through_json():
    """`manifest.json` is how a schema is written down, so this must be lossless."""
    s = _schema()
    back = Schema.model_validate_json(s.model_dump_json())
    assert back == s


def test_json_lists_each_set_sorted():
    """A set's order varies with the hash seed; the JSON keys the workspace's `schemas` table."""
    written = json.loads(pypsa_schema().model_dump_json())
    sets = [written["partial"], *(a["dims"] for a in written["attributes"].values())]
    assert all(s == sorted(s) for s in sets), (
        "the same schema dumps alike in every process"
    )


def test_manifest_with_unknown_key_fails_to_load():
    s = pypsa_schema(attributes={"Generator": {"p_nom": AttributeSpec(dtype="float")}})
    manifest = json.loads(s.model_dump_json())
    manifest["misspelt"] = 1
    with pytest.raises(ValidationError, match="misspelt"):
        Schema.model_validate_json(json.dumps(manifest))


def test_column_types_cover_structural_dims_and_flags():
    s = _schema()
    assert s.column_type("entity") == sqltypes.VARCHAR
    assert s.column_type("timestep") == sqltypes.TIMESTAMP
    # One struct per flag column, a BOOLEAN field per declared dim (https://energy-models.github.io/datarecord/reference/resolution/#the-owner-map), so
    # the map's column set does not widen when a dim is declared.
    for column in ("varies", "broadcast"):
        column_type = s.column_type(column)
        assert column_type == flag_type(tuple(s.dimensions))
        assert "scenario BOOLEAN" in str(column_type)
    assert s.column_type("value") is None
    assert s.value_type("p_nom") == sqltypes.DOUBLE


def test_attributes_need_at_least_one_dim():
    """Attribute data varying over no axis is a table, not a record.

    Rejected at the schema rather than handled in the fold: the owner map's
    flag columns are structs with a field per dim, and DuckDB has no empty
    struct - so forbidding the case is what keeps a placeholder field out of
    every fold.

    Notes
    -----
    - [dimensions](https://energy-models.github.io/datarecord/reference/data-model/)
    """
    with pytest.raises(ValidationError, match="at least one dimension"):
        Schema(attributes={"p_nom": AttributeSpec(dtype="float")})


# -- names (https://energy-models.github.io/datarecord/reference/schema/#names) -----


def _declaring(position: str, name: str) -> Schema:
    """A minimal schema declaring `name` in one position."""
    dim = Dimension(dtype="str")
    attr = AttributeSpec(dtype="float", dims={"entity"})
    if position == "dim":
        return Schema(dimensions={"entity": dim, name: dim}, partial={name})
    if position == "field":
        return Schema(
            dimensions={
                "entity": dim,
                "bus": dim,
                "connection": Dimension(over={"entity": "entity", name: "bus"}),
            },
        )
    return Schema(dimensions={"entity": dim}, attributes={name: attr})


WRITTEN = {
    "value": "a column datarecord writes",
    "Value": "a column datarecord writes",
    "_row": "starts with `_`",
    "a.b": "is not a name",
    "sum": "no reserved word or operator",
    "count": "no reserved word or operator",
    "position": "no reserved word or operator",
    "AND": "no reserved word or operator",
}


@pytest.mark.parametrize(
    ("name", "position"),
    [
        ("value", "dim"),
        ("value", "field"),
        ("value", "attribute"),
        ("Value", "dim"),
        ("_row", "dim"),
        ("a.b", "dim"),
        ("sum", "dim"),
        ("count", "attribute"),
        ("position", "field"),
        ("AND", "dim"),
    ],
)
def test_a_name_that_cannot_be_its_own_column_is_refused(name, position):
    """Every column the format or the fold writes beside a schema's own, and
    anything mathspec's `is_name` refuses, case folded as DuckDB folds it. `value`
    as a dim gave the long file two columns of one name."""
    with pytest.raises(ValidationError) as refused:
        _declaring(position, name)
    message = str(refused.value)
    assert repr(name) in message, "the error names the offending name"
    assert WRITTEN[name] in message, "the error says why the name is refused"
    assert "Rename" in message, "the error says what to do"


def test_names_differing_only_in_case_are_refused():
    """DuckDB resolves `Entity` and `entity` to one column, so declaring both
    would have one read the other's values."""
    with pytest.raises(ValidationError) as refused:
        _declaring("attribute", "Entity")
    message = str(refused.value)
    assert "'Entity'" in message, "the error names the new spelling"
    assert "'entity'" in message, "and the one it clashes with"
    assert "differ only in case" in message, "the error says why"


@pytest.mark.parametrize("name", ["select", "Horizon"])
def test_a_plain_identifier_is_accepted(name):
    """A keyword or mixed case are names."""
    _declaring("dim", name)


# -- dtypes (https://energy-models.github.io/datarecord/reference/schema/#dtypes) ---


@pytest.mark.parametrize(
    ("build", "match"),
    [
        pytest.param(
            lambda: PropertySpec(dtype="datetime"),
            "Input should be 'float', 'int', 'bool' or 'str'",
            id="datetime-property",
        ),
        pytest.param(
            lambda: Dimension(one_of=["a", "b", "a"]),
            r"lists \['a'\] more than once",
            id="one-of-duplicate",
        ),
        pytest.param(
            lambda: Dimension(dtype="int", one_of=[1, 2]),
            "dtype 'int' takes no `one_of`",
            id="one-of-on-int-dim",
        ),
        pytest.param(
            lambda: PropertySpec(dtype="str", one_of="ctype"),
            "exactly one of `dtype` and `one_of`, not both",
            id="property-both",
        ),
        pytest.param(
            lambda: PropertySpec(),
            "exactly one of `dtype` and `one_of`, not neither",
            id="property-neither",
        ),
        pytest.param(
            lambda: Dimension.model_validate({"one_of": "country"}),
            "Input should be a valid tuple",
            id="one-of-a-dim-name-on-a-dim",
        ),
        pytest.param(
            lambda: PropertySpec.model_validate({"one_of": ["lower", "upper"]}),
            "Input should be a valid string",
            id="one-of-a-list-on-a-property",
        ),
    ],
)
def test_a_dtype_takes_its_kinds_mathspec_forms(build, match):
    """A dim may list its labels, a property may refer to a dim, an attribute does neither.

    Notes
    -----
    - [dtypes](https://energy-models.github.io/datarecord/reference/schema/#dtypes)
    """
    with pytest.raises(ValidationError, match=match):
        build()
