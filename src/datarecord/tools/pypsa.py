# SPDX-FileCopyrightText: datarecord contributors
#
# SPDX-License-Identifier: MIT

"""The PyPSA tool: record -> `pypsa.Network` -> record.

The only module that knows PyPSA's network shape - that its axes are
`snapshot`/`period`/`scenario`, that a stochastic network is indexed by
`(scenario, name)`, that its buses and carriers are the `bus` and `carrier`
axes, and how its static/series split maps onto the record's `dimensions/` +
`attributes/` split.

Notes
-----
- [where a value lives](https://energy-models.github.io/datarecord/reference/format/#where-a-value-lives)
- [consuming a record](https://energy-models.github.io/datarecord/reference/tools/)
"""

from __future__ import annotations

import math
import operator
import re
import warnings
from collections import Counter
from collections.abc import Callable, Container, Iterable, Iterator, Mapping, Sequence
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field
from functools import cache, cached_property, partial, reduce
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, ClassVar, NamedTuple

import numpy as np
import pandas as pd
import pyarrow as pa
from duckdb import CoalesceOperator as coalesce
from duckdb import ColumnExpression as col
from duckdb import ConstantExpression as lit
from duckdb import (
    DuckDBPyConnection,
    DuckDBPyRelation,
    Expression,
    row_number,
    sqltypes,
)
from duckdb import StarExpression as star
from duckdb.sqltypes import DuckDBPyType

from datarecord.duck import (
    empty_relation,
    ex_all,
    fn,
    join_on,
    null_safe,
    scratch_table,
)
from datarecord.protocols import Flags, LazyRelations, RecordLike, Relations
from datarecord.resolve.fold import Fold
from datarecord.resolve.record import Record
from datarecord.schema.categories import matching, with_defaults
from datarecord.schema.dtypes import DUCK_TYPES
from datarecord.schema.schema import Schema as RecordSchema
from datarecord.schema.schema import cast_declared, packed, unpacked
from datarecord.schema.specs import (
    AttributeSpec,
    Dimension,
    PropertySpec,
)
from datarecord.select import Selection, select
from datarecord.settle import settle, uncovered
from datarecord.tools.base import (
    Requirements,
    Schema,
    Tool,
    UnsupportedRecordError,
)

if TYPE_CHECKING:
    import pypsa

SNAPSHOT, PERIOD, SCENARIO = "snapshot", "period", "scenario"
#: The values in one batch of a melted series, about a parquet row group.
_MELT_BATCH = 122_880
#: PyPSA's name for a multi-period snapshot's inner level: the dimension of those
#: timesteps, a field of the multi-dimension `snapshot` beside `period`.
TIMESTEP = "timestep"
#: A scenario's weight, not PyPSA's `weight`: that name is a Generator attribute,
#: and a name holds one spec record-wide.
SCENARIO_WEIGHT = "scenario_weight"
ENTITY, BUS, CARRIER, CONNECTION = "entity", "bus", "carrier", "connection"
#: A field of `connection`: PyPSA's number in `bus0`, `bus1`, ..., and a one-port type's `bus` port `0`.
PORT = "port"
SUB_NETWORK = "sub_network"
GLOBAL_CONSTRAINT = "global_constraint"
LINE_TYPE, TRANSFORMER_TYPE = "line_type", "transformer_type"
CTYPE = "ctype"
#: `ctype` as a `default_by` names it, by its subject.
BY_CTYPE = f"{ENTITY}.{CTYPE}"
#: The PyPSA types of catalog metadata, each a dimension whose every column is a property.
_CATALOG_TYPES = {"LineType": LINE_TYPE, "TransformerType": TRANSFORMER_TYPE}
#: The PyPSA types whose members are labels of a dimension of their own, not entities.
_AXIS_TYPES = {
    "Bus": BUS,
    "Carrier": CARRIER,
    "SubNetwork": SUB_NETWORK,
    "GlobalConstraint": GLOBAL_CONSTRAINT,
    **_CATALOG_TYPES,
}
#: The PyPSA type of each `_AXIS_TYPES` dimension, the `component` a shape on it names.
_TYPE_OF = {dim: ctype for ctype, dim in _AXIS_TYPES.items()}
#: PyPSA's type whose members are no labels: each is a property of the label it outlines.
_SHAPE = "Shape"
#: What names a property as a shape's geometry, the shape's `type` after it.
_SHAPE_PREFIX = "shape_"
#: The dimensions of a record's rows, which no custom column may be named like.
_ROW_DIMS = frozenset({SNAPSHOT, TIMESTEP, PERIOD, SCENARIO, ENTITY, CONNECTION})
#: The period a `GlobalConstraint` applies in, NULL applying in every period.
_INVESTMENT_PERIOD = "investment_period"
#: The registry inputs declared as properties, by subject: what describes a
#: label rather than data a model optimises against. `entity` also has
#: `ctype`, a property of `_REFERS` is one of its dimension, and a
#: `_CATALOG_TYPES` dimension takes every registry input as a property.
_PROPERTIES = {
    ENTITY: ("carrier", "sign", "type"),
    BUS: ("carrier", "type", "x", "y", "unit", "location"),
    CARRIER: ("color", "nice_name"),
    SUB_NETWORK: (CARRIER,),
    GLOBAL_CONSTRAINT: (BUS, "type", "sense", "carrier_attribute", _INVESTMENT_PERIOD),
}
#: The registry inputs naming a label, by the dimension they name it of.
_REFERS = {CARRIER: CARRIER, BUS: BUS, _INVESTMENT_PERIOD: PERIOD}
#: The text inputs of `_REFERS` whose PyPSA `""` names no label, stored as NULL.
_EMPTY_IS_NONE = frozenset({CARRIER, BUS})
#: How a SubNetwork's `carrier` is described, PyPSA registering it as an output.
_SUB_NETWORK_CARRIER = "The carrier of a sub-network's buses."
#: How a shape's geometry and a dimension shapes make are described.
_GEOMETRY = "A shape outlining the label, as WKT in the CRS `meta` names."
_SHAPE_DIM = "A label that shapes outline."
REQUIRED_DIMS = frozenset({SNAPSHOT, PERIOD, SCENARIO})
#: The attributes PyPSA keeps the same in every scenario: mirrors the local
#: `INVARIANT_ATTRS` of `pypsa.consistency.check_scenario_invariant_attributes`.
_SCENARIO_INVARIANT = frozenset(
    {
        "name",
        "bus",
        "type",
        "p_nom_extendable",
        "s_nom_extendable",
        "e_nom_extendable",
        "p_nom_mod",
        "s_nom_mod",
        "e_nom_mod",
        "committable",
        "sign",
        "carrier",
        "weight",
        "p_nom_opt",
        "s_nom_opt",
        "e_nom_opt",
        "build_year",
        "lifetime",
        "active",
    }
)
#: The `meta` key naming, per component type, the custom static columns it was
#: exported with: the part of `_taken`'s vocabulary the registry lacks.
_CUSTOM = "custom_columns"
#: How close two floats held by members of a collection agree, as `numpy.isclose`'s defaults.
_RTOL, _ATOL = 1e-5, 1e-8
#: The DuckDB types `_clash` compares within that tolerance.
_FLOATS = (sqltypes.DOUBLE, sqltypes.FLOAT)
#: A row's position in its relation, from 1, as `Index` orders by.
_POS = row_number().over().alias("_pos")
#: A static column naming a member's bus: a one-port type's `bus`, a branch's `bus0`, ...
_BUS_COLUMN = re.compile(r"bus\d*")
#: The page setting the order in which a plan's steps build a network.
_STEPS = "https://energy-models.github.io/datarecord/reference/tools/#building-a-plan-step-by-step"


@dataclass(frozen=True)
class _Weighting:
    """One column of the weighting frame PyPSA keeps beside an axis."""

    dim: str
    column: str
    description: str


#: Every axis weighting, by the attribute over its axis it is stored as.
_WEIGHTINGS = {
    SCENARIO_WEIGHT: _Weighting(
        SCENARIO, "weight", "How much this scenario counts in the expectation."
    ),
    "snapshot_weighting_objective": _Weighting(
        SNAPSHOT, "objective", "How much this snapshot counts in the objective."
    ),
    "snapshot_weighting_stores": _Weighting(
        SNAPSHOT, "stores", "How long this snapshot lasts for a store's energy."
    ),
    "snapshot_weighting_generators": _Weighting(
        SNAPSHOT,
        "generators",
        "How much this snapshot counts towards a generator's energy limits.",
    ),
    "period_weighting_objective": _Weighting(
        PERIOD, "objective", "How much this period counts in the objective."
    ),
    "period_weighting_years": _Weighting(
        PERIOD, "years", "How many years this period lasts."
    ),
}

#: PyPSA's `defaults["typ"]` -> the mathspec dtype stored, `str` for anything unlisted.
_DTYPES = {bool: "bool", int: "int", float: "float", str: "str"}


def _default(value: Any) -> Any:
    """One `defaults["default"]` cell as JSON-storable, NaN as absent."""
    if isinstance(value, float) and math.isnan(value):
        return None
    return value.item() if isinstance(value, np.generic) else value


def _same(a: Any, b: Any) -> bool:
    """Whether two `_default` values are one default, `True` and `1` being two."""
    return type(a) is type(b) and a == b


def _text(value: Any) -> str | None:
    """One `unit`/`description` cell as text, None (undeclared, not blank) where PyPSA has none.

    Notes
    -----
    - [unit and description](https://energy-models.github.io/datarecord/reference/schema/#unit-and-description)
    """
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return None
    text = str(value).strip()
    return text or None


@dataclass(frozen=True)
class NetworkShape:
    """PyPSA's reading of a record's axis frames: `snapshot` is time, a non-empty `scenario` stochastic.

    Notes
    -----
    - [consuming a record](https://energy-models.github.io/datarecord/reference/tools/)
    """

    schema: RecordSchema
    dimensions: Relations

    def _axis(self, dim: str) -> pd.DataFrame:
        """`dim`'s axis as a DataFrame, empty where the record holds no rows of it."""
        rel = self.dimensions.get(dim)
        return rel.df() if rel is not None else pd.DataFrame(columns=[dim])

    @cached_property
    def snapshots(self) -> pd.DataFrame:
        """The `snapshot` axis in axis order, a multi-dimension's tuples as a column per field."""
        rel = self.dimensions.get(SNAPSHOT)
        if rel is None:
            return pd.DataFrame(columns=[SNAPSHOT])
        return unpacked(self.schema, SNAPSHOT, rel).df()

    @property
    def snapshot_levels(self) -> pd.DataFrame:
        """`snapshots` as PyPSA's index levels: `(period, timestep)` where a snapshot has a period, else the one column as `snapshot`.

        So a multi-period record selected at one period is indexed by its timesteps.
        """
        if PERIOD in self.snapshots:
            return self.snapshots[[PERIOD, TIMESTEP]]
        return self.snapshots.set_axis([SNAPSHOT], axis=1)

    @cached_property
    def periods(self) -> pd.DataFrame:
        return self._axis(PERIOD)

    @cached_property
    def scenarios(self) -> pd.DataFrame:
        return self._axis(SCENARIO)

    @property
    def stochastic(self) -> bool:
        return not self.scenarios.empty

    @property
    def multiperiod(self) -> bool:
        return not self.periods.empty


def _shape_properties(schema: RecordSchema, dim: str) -> list[str]:
    """The properties of `dim` that hold a shape's geometry, named `shape_{type}`."""
    held = schema.properties.get(dim, {})
    return [name for name in held if name.startswith(_SHAPE_PREFIX)]


def _own_dims(schema: RecordSchema) -> list[str]:
    """The dimensions `schema` declares that PyPSA's does not and no shape made: a collection's, in declared order.

    A dimension outside PyPSA's schema that holds a shape's geometry
    (`_shape_properties`) is one shapes made, not a collection's.

    Notes
    -----
    - [a collection](https://energy-models.github.io/datarecord/reference/tools/#a-collection)
    - [geometry](https://energy-models.github.io/datarecord/reference/tools/#geometry)
    """
    declared = _registry().schema.dimensions
    return [
        d
        for d in schema.dimensions
        if d not in declared and not _shape_properties(schema, d)
    ]


def _rebuilt(schema: RecordSchema, **fields: Any) -> RecordSchema:
    """`schema` with `fields` replaced, validated afresh."""
    return RecordSchema(**{**schema.model_dump(), **fields})


#: PyPSA's `build_year` and `lifetime` where a record declares no default.
_ACTIVE_FALLBACK = {"build_year": 0, "lifetime": math.inf}
#: The dimensions a network is built from a selection squeezing, beside a record's own.
_SQUEEZABLE = frozenset({PERIOD, SCENARIO})
#: The keywords selecting snapshots, at all of which a results layer restates a series.
_TIME = frozenset({SNAPSHOT, TIMESTEP, PERIOD})
#: The dimensions PyPSA holds a value over, which an attribute its registry declares no spec of may be over.
_HELD = frozenset({ENTITY, CONNECTION, SCENARIO, SNAPSHOT, *_AXIS_TYPES.values()})


def _root(record: RecordLike) -> RecordLike:
    """The record `record` selects from, itself where it is no `Selection`."""
    return record.base if isinstance(record, Selection) else record


def _squeezed(record: RecordLike) -> frozenset[str]:
    """The dimensions a selection squeezes out of its base, none for any other record."""
    dims = record.schema.dimensions
    return frozenset(d for d in _root(record).schema.dimensions if d not in dims)


def _narrowed(record: RecordLike) -> RecordLike:
    """`record`, a selection building a network, selected once more as PyPSA holds it; any other record as it is.

    A period holding no kept snapshot goes, and an entity attached to a bus
    the selection drops. Where the selection holds fewer periods than its
    base, an entity active in none of them goes (`_active`). A selection keeping a
    dimension of the record's own is left as it is: `verify` reports the dimension, and
    `PyPSACollection` narrows each member.

    Raises
    ------
    ValueError
        If the selection squeezes a dimension but `period`, `scenario` or a dimension of
        the record's own, holds no snapshot, or as `_active` does.

    Notes
    -----
    - [selecting before a build](https://energy-models.github.io/datarecord/reference/tools/#selecting-before-a-build)
    """
    if not isinstance(record, Selection):
        return record
    base = record.base
    refused = sorted(_squeezed(record) - _SQUEEZABLE - set(_own_dims(base.schema)))
    if refused:
        msg = (
            f"A network is built from a selection squeezing `period`, `scenario` "
            f"or a dimension of the record's own, not {refused}: select one label as a "
            "list of one to keep the dimension"
        )
        raise ValueError(msg)
    snapshots = _axis_labels(record, SNAPSHOT)
    if not snapshots:
        msg = (
            f"A network is built from a selection holding no snapshot: {record.labels}"
        )
        raise ValueError(msg)
    if _own_dims(record.schema):
        return record
    labels: dict[str, Any] = {}
    selected: list[Any] | None = None
    if PERIOD in _squeezed(record):
        selected = [record.labels[PERIOD]]
    elif _multiperiod(record):
        axis = _axis_labels(record, PERIOD)
        held = {s[PERIOD] for s in snapshots}
        periods = [p for p in axis if p in held]
        if len(periods) < len(axis):
            labels[PERIOD] = periods
        if len(periods) < len(_axis_labels(base, PERIOD)):
            selected = periods
    entities = _axis_labels(record, ENTITY)
    kept = set(entities) - _detached(record)
    if selected is not None:
        kept &= _active(record, selected)
    if len(kept) < len(entities):
        labels[ENTITY] = [e for e in entities if e in kept]
    return record.select(**labels) if labels else record


def _detached(record: Selection) -> set[Any]:
    """The entities with a connection to a bus `record` drops, which PyPSA would hold dangling."""
    connections = _record_connections(record.base)
    if connections is None or BUS not in record.schema.dimensions:
        return set()
    buses = _axis_labels(record, BUS)
    return set(connections.loc[~connections[BUS].isin(buses), ENTITY])


def _untimed(record: RecordLike) -> RecordLike:
    """`record` at every snapshot of its base: a selection without its keywords selecting snapshots (`_TIME`)."""
    if not isinstance(record, Selection):
        return record
    rest = {k: v for k, v in record.labels.items() if k not in _TIME}
    return select(record.base, **rest) if rest else record.base


def _equal_weighting(labels: Iterable[Any]) -> pd.DataFrame:
    """PyPSA's scenario weighting frame of `labels`, each weighing equally."""
    index = pd.Index(labels, name=SCENARIO)
    return pd.DataFrame({"weight": 1 / len(index)}, index=index)


def _scenario_weights(record: RecordLike, scenarios: pd.Series) -> pd.Series:
    """The weights of `scenarios`, `record`'s scenario axis, renormalised where it holds fewer than its base.

    A scenario no row reaches takes its equal share of the base's whole axis
    first, so the weights PyPSA requires sum to 1.

    Raises
    ------
    ValueError
        If the kept scenarios weigh nothing in all.
    """
    whole = _equal_weighting(_axis_labels(_root(record), SCENARIO))
    weights = _weightings(record, SCENARIO, whole.loc[scenarios])["weight"]
    if len(weights) == len(whole):
        return weights
    if not weights.sum() > 0:
        msg = f"The selection keeps scenarios {list(weights.index)} weighing nothing in all"
        raise ValueError(msg)
    return weights / weights.sum()


def _axis_labels(record: RecordLike, dim: str) -> list[Any]:
    """`dim`'s labels in axis order, none where the record holds no axis of it."""
    axis = record.dimensions.get(dim)
    return [] if axis is None else [label for (label,) in axis.fetchall()]


def _resolved(record: RecordLike, fallbacks: Mapping[str, float]) -> pd.DataFrame:
    """Each attribute of `fallbacks` of each entity, a column each, indexed by entity: its row, else the declared default, else its fallback.

    Raises
    ------
    ValueError
        If an entity holds several values of one: the selection keeps a dimension it varies over.
    """
    schema = record.schema
    frame = record.properties[ENTITY].project(col(ENTITY), col(CTYPE)).df()
    entities = {ENTITY: record.dimensions[ENTITY]}
    over = Flags(frozenset(entities), frozenset(entities))
    columns = {}
    for attr, fallback in fallbacks.items():
        declared = pd.Series(None, index=frame.index, dtype=object)
        if attr in schema.attributes:
            declared = frame[CTYPE].map(
                lambda c, attr=attr: schema.default_for(attr, **{CTYPE: c})
            )
        default = declared.where(declared.notna(), fallback).astype(float)
        rows = record.attributes.get(attr)
        held = pd.DataFrame(columns=[ENTITY, "value"])
        if rows is not None:
            held = settle(rows, entities, over).df()
        kept = [c for c in held.columns if c in schema.dimensions and c != ENTITY]
        if held[kept].notna().any(axis=None):
            msg = f"`{attr}` varies over a dimension the selection keeps, of {kept}: select one label of it"
            raise ValueError(msg)
        by_entity = held.set_index(ENTITY)["value"]
        columns[attr] = frame[ENTITY].map(by_entity).astype(float).fillna(default)
    return pd.DataFrame(columns).set_axis(frame[ENTITY])


def _active_in(
    start: pd.Series, lifetime: pd.Series, periods: Iterable[Any]
) -> pd.Series:
    """Whether PyPSA holds each active in one of `periods`: `build_year <= period < build_year + lifetime`."""
    return reduce(
        lambda a, b: a | b, ((start <= p) & (p < start + lifetime) for p in periods)
    )


def _active(record: RecordLike, periods: list[Any]) -> set[Any]:
    """The entities PyPSA holds active in one of `periods` (`_active_in`).

    An entity with no row takes the declared default, else PyPSA's.

    Raises
    ------
    ValueError
        If an entity holds several values of one: the selection keeps a dimension it varies over.
    """
    resolved = _resolved(record, _ACTIVE_FALLBACK)
    kept = _active_in(resolved["build_year"], resolved["lifetime"], periods)
    return set(kept.index[kept])


def _live(c: pypsa.Components, periods: Iterable[Any]) -> pd.Index:
    """The names of `c` PyPSA holds active in one of `periods` (`_active_in`), every name of a type without `build_year` and `lifetime`."""
    static = c.static
    if not {*_ACTIVE_FALLBACK} <= set(static.columns):
        return _names(static.index).unique()
    active = _active_in(static["build_year"], static["lifetime"], periods)
    return _names(static.index[active.to_numpy()]).unique()


def _multiperiod(record: RecordLike) -> bool:
    """Whether `record` is multi-period: its `snapshot` is a multi-dimension over `period`."""
    spec = record.schema.dimensions.get(SNAPSHOT)
    return spec is not None and PERIOD in (spec.over or {})


def _unheld(record: RecordLike, flags: Mapping[str, Flags]) -> dict[str, list[str]]:
    """Each attribute of `flags`, with the dimensions its registry spec lacks along which its rows differ (`_apart`).

    A network holds one value of the attribute across such a dimension, so it
    would keep one row's and drop the others. An attribute the registry
    declares no spec of is held over `_HELD`. A dimension of the record's own is
    left to `_unsupported_dims`.

    Notes
    -----
    - [selecting before a build](https://energy-models.github.io/datarecord/reference/tools/#selecting-before-a-build)
    """
    specs = _registry().schema.attributes
    own = set(_own_dims(record.schema))
    unheld: dict[str, list[str]] = {}
    for attr, f in flags.items():
        spec = specs.get(attr)
        beyond = f.varies - (_HELD if spec is None else spec.dims) - own
        if dims := [d for d in sorted(beyond) if _apart(record, attr, d)]:
            unheld[attr] = dims
    return unheld


def _apart(record: RecordLike, attr: str, dim: str) -> bool:
    """Whether `record` holds more than one label of `dim` and a row of `attr` names one.

    The rows, not `Flags.varies`, which a selection overstates; the axis, not
    the labels the rows name, since a row naming one label leaves the others
    at the default.
    """
    if len(record.dimensions[dim]) < 2:
        return False
    return bool(
        record.attributes[attr].filter(col(dim).isnotnull()).limit(1).fetchall()
    )


def _one_labelled(record: RecordLike) -> dict[str, DuckDBPyRelation]:
    """Each dimension but `snapshot` that `record` holds exactly one label of, with its axis, for `settle`.

    Over one label, the row naming it is kept over one leaving it NULL. Over
    several, a row naming one is refused before (`_unheld`) unless PyPSA holds
    the dimension, so settling would only copy a NULL row to every label. A NULL
    `snapshot` marks a static row (`_assign_static`), which settling would
    give the one snapshot's label.
    """
    return {
        dim: rel
        for dim, rel in record.dimensions.items()
        if dim != SNAPSHOT and len(rel) == 1
    }


def _bounded(record: RecordLike) -> bool:
    """Whether every row of `record` names labels of its axes alone, as a `Record`'s and a selection of one's do.

    The protocol promises it of no other record, whose rows a plan restricts
    to its members and snapshots instead.

    Notes
    -----
    - [labels](https://energy-models.github.io/datarecord/reference/layers/#labels)
    - [removing labels](https://energy-models.github.io/datarecord/reference/layers/#removing-labels)
    """
    return isinstance(_root(record), Record)


def _alone(
    record: RecordLike, read: Mapping[str, _TypeMembers]
) -> dict[str, frozenset[str]]:
    """Per type of `read`, the attributes whose rows reach a member of no other type; none where an entity is a member of no type.

    Such a row reaches no category, so no type's `reached` tells of it. In a
    `_bounded` record each row of an attribute of the type's then names a
    member of it.
    """
    entities = record.dimensions.get(ENTITY)
    typed = sum(len(members.entities) for members in read.values())
    if entities is None or typed < len(entities):
        return {}
    holders = Counter(attr for members in read.values() for attr in members.reached)
    return {
        ctype: frozenset(attr for attr in members.reached if holders[attr] == 1)
        for ctype, members in read.items()
    }


# -- long -> wide -----------------------------------------------------------


@dataclass(frozen=True, eq=False, repr=False)
class Index:
    """A temporary DuckDB table of rows, its index's levels, its columns and `_pos`, their row position, and their pandas frame.

    `rel` is the temporary table the `Index` was built with, valid inside the
    `with` block that made it. From a relation, the first read of `frame`
    costs one scan of the table's key columns.
    """

    rel: DuckDBPyRelation
    #: The table's columns that key a row, one per level of the frame's index.
    keys: tuple[str, ...]
    #: The frame the table was made from; `None` where it was made from a relation.
    _given: pd.DataFrame | None = None

    @property
    def levels(self) -> tuple[str, ...]:
        """The names of the frame's index levels, known without the frame: `keys`, with `entity` as PyPSA's `name`."""
        return tuple("name" if key == ENTITY else key for key in self.keys)

    @cached_property
    def frame(self) -> pd.DataFrame:
        """The rows in `_pos` order, indexed by their levels."""
        if self._given is not None:
            return self._given
        keys = list(self.keys)
        ordered = self.rel.project(*map(col, keys), col("_pos")).order("_pos").df()
        keyed = ordered[keys].astype(object).set_axis(self.levels, axis=1)
        return pd.DataFrame(index=keyed.set_index(list(self.levels)).index)

    @property
    def index(self) -> pd.Index:
        """The entries, in table order."""
        return self.frame.index

    @classmethod
    @contextmanager
    def from_pandas(
        cls, entries: pd.Index | pd.DataFrame, con: DuckDBPyConnection
    ) -> Iterator[Index]:
        """`entries` keyed by its index's own levels, one row per entry in its order, as a temporary table for the `with` block.

        A frame's columns are columns of the table beside the levels.

        Notes
        -----
        - [why DuckDB must be able to estimate each relation](https://energy-models.github.io/datarecord/about/storage/#why-duckdb-must-be-able-to-estimate-each-relation)
        """
        frame = (
            entries
            if isinstance(entries, pd.DataFrame)
            else pd.DataFrame(index=entries)
        )
        df = frame.reset_index()
        with scratch_table(con, con.from_df(df).project(star(), _POS)) as rel:
            yield cls(rel, tuple(frame.index.names), frame)

    @classmethod
    @contextmanager
    def from_relation(
        cls, rel: DuckDBPyRelation, keys: Sequence[str], con: DuckDBPyConnection
    ) -> Iterator[Index]:
        """`rel`, which carries `_pos`, as a temporary table for the `with` block, its frame indexed by `keys` as `c.static` is.

        Notes
        -----
        - [why DuckDB must be able to estimate each relation](https://energy-models.github.io/datarecord/about/storage/#why-duckdb-must-be-able-to-estimate-each-relation)
        """

        with scratch_table(con, rel) as table:
            yield cls(table, tuple(keys))


def _positioned(members: DuckDBPyRelation, scenarios: Index | None) -> DuckDBPyRelation:
    """`members` with `_pos`, their position in `c.static`.

    `c.static` holds a stochastic network's members scenario by scenario in
    `scenarios` order, each in `members` order, and a member at a scenario
    `scenarios` lacks last, where `add_static` refuses it.
    """
    held = members.project(star(), _POS)
    if scenarios is not None:
        at = scenarios.rel.project(col(SCENARIO), col("_pos").alias("_spos"))
        on = col("m", SCENARIO) == col("sc", SCENARIO)
        order = [col("sc", "_spos").nulls_last(), col("m", "_pos")]
        held = (
            held.set_alias("m")
            .join(at.set_alias("sc"), on, how="left")
            .project(
                *(col("m", c) for c in members.columns),
                row_number().over(order_by=order).alias("_pos"),
            )
        )
    return held


def _listed(members: Index) -> DuckDBPyRelation:
    """The rows of a member table in `c.static` order, without `_pos`."""
    return members.rel.order("_pos").project(star(exclude=["_pos"]))


def _assign_static(
    members: Index,
    attributes: Mapping[str, AttributePlan],
    keys: Sequence[str],
    levels: Sequence[str],
    scenarios: pd.Index | None,
    con: DuckDBPyConnection,
) -> pd.DataFrame:
    """`members` with each attribute's static rows assigned: the wide frame indexed by `keys`, in member order, scenario by scenario in `scenarios` order where given.

    A static row is NULL in each of `levels`. An attribute that only some
    rows address by `snapshot` gives no column.

    Notes
    -----
    - [flags](https://energy-models.github.io/datarecord/reference/record/#flags)
    """
    picked = {
        attr: held.rows for attr, held in attributes.items() if _static_held(held.flags)
    }
    frame = _left_join_values(members.rel, picked, keys, levels, con)
    if scenarios is not None:
        frame = frame.sort_values(
            SCENARIO, kind="stable", key=lambda s: s.map(scenarios.get_loc)
        )
    return frame.set_index(list(keys))


def _at_each_scenario(
    rel: DuckDBPyRelation, scenarios: DuckDBPyRelation
) -> DuckDBPyRelation:
    """`rel`, over no `scenario`, at each of `scenarios`, as the broadcast rule reads it."""
    over = frozenset({SCENARIO})
    unset = rel.project(star(), lit(None).cast(sqltypes.VARCHAR).alias(SCENARIO))
    return settle(unset, {SCENARIO: scenarios}, Flags(frozenset(), over))


def _left_join_values(
    static: DuckDBPyRelation,
    values: Mapping[str, DuckDBPyRelation],
    keys: Sequence[str],
    levels: Sequence[str],
    con: DuckDBPyConnection,
) -> pd.DataFrame:
    """`static` with the static rows of each of `values` left-joined on `keys` as its named column, in `_pos` order, `_pos` dropped.

    A value fills its column where `static` has none, and one with no static
    row is dropped. `static` is a table, and each relation of `values` is held
    in a table of its own for the joins: chaining them over the deep lazy
    trees is quadratic in the attribute count.

    Parameters
    ----------
    values
        Long rows carrying `keys`, `levels` and `value`, by the column they
        fill; a row NULL in each of `levels` is static, one per key.
    """
    untimed = _untimed_rows(levels)
    with ExitStack() as tables:
        joined = static.set_alias("s")
        exprs = {}
        for i, (name, long) in enumerate(values.items()):
            alias = f"a{i}"
            held = long.filter(untimed).project(*(col(k) for k in keys), col("value"))
            picked = tables.enter_context(scratch_table(con, held)).set_alias(alias)
            joined = joined.join(
                picked, ex_all(col("s", k) == col(alias, k) for k in keys), how="left"
            )
            value = col(alias, "value")
            exprs[name] = (
                coalesce(value, col("s", name)) if name in static.columns else value
            ).alias(name)
        return (
            joined.project(
                *(col("s", c) for c in static.columns if c not in exprs),
                *exprs.values(),
            )
            .order(col("_pos"))
            .project(star(exclude=["_pos"]))
            .df()
        )


def _static_held(flags: Flags) -> bool:
    """Whether an attribute's static rows give a column of the static frame: not one that only some rows address by `snapshot`."""
    return SNAPSHOT in flags.broadcast or SNAPSHOT not in flags.varies


def _untimed_rows(levels: Iterable[str]) -> Expression:
    """Whether a long row is static: NULL in each snapshot level."""
    return ex_all(col(level).isnull() for level in levels)


def _series_frame(
    rows: DuckDBPyRelation,
    keys: Sequence[str],
    snapshots: Index,
    members: Index,
    static_index: pd.Index,
    holders: pd.Index | None,
    call: str,
) -> pd.DataFrame:
    """Scatter long series rows into the float `n.snapshots x static_index` frame, NaN where no row is.

    Only the columns the rows fill, in `static_index` order: PyPSA takes
    every column given as a series, so completing them would move a static
    component into `dynamic`. A row is placed by the positions of its
    snapshot and of its member by `keys`, so a name never becomes an SQL
    identifier. A row's snapshot is matched by the levels of `snapshots`, and
    its member by `members`, whose entries are `static_index`'s.

    The columns are `holders` where given, so `rows` is read once, and else
    the members `rows` names, read in a pass of their own. `call` opens the
    message of a `ValueError` where `holders` names no member of
    `static_index`, a row is at a member outside `holders`, or a holder has
    no row.
    """
    levels = list(snapshots.index.names)
    if holders is None:
        present = _present(rows, members.rel, keys)
    else:
        present = _declared(holders, static_index, call)
    wide, seen = _scatter(
        rows, members.rel, keys, snapshots, levels, present, static_index, call
    )
    if holders is not None and not seen.all():
        msg = (
            f"{call} declares holders {_some(static_index[present[~seen] - 1])} "
            f"that no row of the column is at; declare only the members with "
            f"a series"
        )
        raise ValueError(msg)
    return pd.DataFrame(
        wide, index=snapshots.index, columns=static_index[present - 1], copy=False
    )


def _declared(holders: pd.Index, static_index: pd.Index, call: str) -> np.ndarray:
    """The sorted `_pos` of each of `holders` in `static_index`, raising where one is not in it."""
    at = static_index.get_indexer(holders)
    if (at < 0).any():
        msg = (
            f"{call} declares holders {_some(holders[at < 0])} that are no "
            f"member in `n`; declare members of the type only"
        )
        raise ValueError(msg)
    return np.unique(at) + 1


def _some(entries: pd.Index) -> list:
    """The first three of `entries`, for a message."""
    return entries[:3].tolist()


def _present(
    rows: DuckDBPyRelation, columns: DuckDBPyRelation, keys: Sequence[str]
) -> np.ndarray:
    """The sorted `_pos` of each row of `columns` that a row of `rows` names by `keys`."""
    on_keys = ex_all(col("r", k) == col("k", k) for k in keys)
    held = rows.project(*(col(k) for k in keys)).distinct().set_alias("r")
    return np.sort(held.join(columns.set_alias("k"), on_keys).fetchnumpy()["_pos"])


def _scatter(
    rows: DuckDBPyRelation,
    columns: DuckDBPyRelation,
    keys: Sequence[str],
    snapshots: Index,
    levels: Sequence[str],
    present: np.ndarray,
    static_index: pd.Index,
    call: str,
) -> tuple[np.ndarray, np.ndarray]:
    """`rows` placed into a float array of a row per snapshot and a column per `present`, NaN where no row is, and whether each column received a row.

    The array is allocated first and the rows are scattered into it batch by
    batch, so it holds about the array and one batch, not every row's
    positions beside it. A row's member is matched in `columns`, whose
    `_pos` index `static_index` from 1, by `keys`, and its snapshot by
    `levels`. A row at a member outside `present` raises `ValueError`,
    `call` opening the message.
    """
    slot = np.full(len(static_index) + 1, -1, dtype=np.int64)
    slot[present] = np.arange(len(present))
    wide = np.full((len(snapshots.index), len(present)), np.nan)
    seen = np.zeros(len(present), dtype=bool)
    stamps = snapshots.rel.set_alias("s")
    placed = (
        rows.set_alias("r")
        .join(columns.set_alias("k"), ex_all(col("r", k) == col("k", k) for k in keys))
        .join(stamps, ex_all(col("r", g) == col("s", g) for g in levels))
        .project(col("s", "_pos"), col("k", "_pos").alias("_col"), col("r", "value"))
    )
    for batch in placed.to_arrow_reader():
        pos, column, value = (a.to_numpy(zero_copy_only=False) for a in batch.columns)
        at = slot[column]
        if (at < 0).any():
            outside = static_index[np.unique(column[at < 0]) - 1]
            msg = (
                f"{call} finds rows at {_some(outside)}, which are no declared "
                f"holder; declare every member with a series"
            )
            raise ValueError(msg)
        wide[pos - 1, at] = value
        seen[at] = True
    return wide, seen


# -- build -------------------------------------------------------------------


def _own_static(c: pypsa.Components) -> pd.DataFrame:
    """`c.static` less the rows named as in PyPSA's standard type library, edited or not, its custom columns of dtype `object` cast to the dtype they are declared with (`_column_dtype`).

    Notes
    -----
    - [standard types](https://energy-models.github.io/datarecord/reference/tools/#standard-types)
    """
    library = c.standard_types
    static = c.static
    if library is not None:
        level = "name" if isinstance(static.index, pd.MultiIndex) else None
        static = static.drop(library.index, level=level, errors="ignore")
    typed = {
        name: _cast_column(static[name])
        for name in _custom_names(c)
        if static[name].dtype == object
    }
    return static.assign(**typed) if typed else static


def _exported(c) -> bool:
    """Whether `c`'s members belong in a record at all: those it holds beyond PyPSA's library (`_own_static`)."""
    return not _own_static(c).empty


def _as_entities(c) -> bool:
    """Whether `c`'s members are written as entities, not as labels of their own dimension or as shapes."""
    return _exported(c) and c.name not in {*_AXIS_TYPES, _SHAPE}


def _names(index: pd.Index) -> pd.Index:
    """The `name` level of a static index, `(scenario, name)` on a stochastic network."""
    return index.get_level_values("name") if isinstance(index, pd.MultiIndex) else index


def _melt_batch(
    labels: dict[str, pd.Index],
    steps: int,
    column: pa.Array,
    positions: pa.Array,
    values: pa.Array,
) -> pa.RecordBatch:
    """The long rows of the series of `labels`, whose values start at the beginning of `values`.

    `column` and `positions` are a full batch's label index and 1-based
    position, shared by every batch and sliced for the last, so a batch adds
    only its labels to what the frame already holds.
    """
    rows = len(labels[ENTITY]) * steps
    index = column.slice(0, rows)
    return pa.RecordBatch.from_pydict(
        {
            **{
                k: pa.DictionaryArray.from_arrays(index, pa.array(v))
                for k, v in labels.items()
            },
            "_pos": positions.slice(0, rows),
            "value": values.slice(0, rows),
        }
    )


def _series_labels(columns: pd.Index) -> dict[str, pd.Index]:
    """The entity of each column of a dynamic frame, and its scenario on a stochastic network."""
    labels = {ENTITY: columns.get_level_values(-1)}
    if isinstance(columns, pd.MultiIndex):
        labels[SCENARIO] = columns.get_level_values(0).astype(str)
    return labels


def _unscoped(
    frame: pd.DataFrame, keys: list[str], what: str, con: DuckDBPyConnection
) -> pd.DataFrame:
    """`frame` less `scenario`, one row per `keys`: a member or connection is not scoped per scenario.

    Raises
    ------
    ValueError
        If a column's values at one row of `keys` differ by scenario (`_agreed`).
    """
    if SCENARIO not in frame.columns:
        return frame
    unscoped = frame.drop(columns=[SCENARIO]).drop_duplicates(subset=keys)
    if unscoped.empty:
        return unscoped
    scoped = frame.set_index([SCENARIO, *keys])
    for column in scoped.columns:
        by = scoped[column].groupby(level=SCENARIO, sort=False)
        values = {s: v.droplevel(SCENARIO) for s, v in by}
        _agreed(what, column, values, SCENARIO, con, "the scenarios")
    return unscoped


def _union_all(rels: Iterable[DuckDBPyRelation | None]) -> DuckDBPyRelation | None:
    """`rels` but each `None` as one positional `UNION ALL`, `None` where there are none."""
    held = [r for r in rels if r is not None]
    return reduce(DuckDBPyRelation.union, held) if held else None


def _entity_rows_at(rel: DuckDBPyRelation, port: int) -> DuckDBPyRelation | None:
    """`rel`'s rows keyed by a connection at `port`, keyed by its entity as `entity` instead; `None` where `rel` has no `connection`."""
    if CONNECTION not in rel.columns:
        return None
    connection = col(CONNECTION)
    rest = [col(c) for c in rel.columns if c not in (ENTITY, CONNECTION)]
    return rel.filter(connection[PORT] == lit(port)).project(
        connection[ENTITY].alias(ENTITY), *rest
    )


@dataclass
class _BaseRows:
    """`base`'s rows of one attribute, at a port as plain `entity` rows, which an export compares its own with."""

    rel: DuckDBPyRelation
    _statics: dict[str, pd.DataFrame | None] = field(default_factory=dict)

    def static(self, dim: str) -> pd.DataFrame | None:
        """`rel` keyed by `dim`, one `(entity, scenario, value, static)` per entity and scenario; `None` where it has no `dim`.

        A row is static where no dimension but `dim` and `scenario` is set, and an
        entity at a scenario where each of its rows is; only then is `value`
        its one row's. Aggregated in DuckDB once per `dim`: a series' rows
        never reach pandas.
        """
        if dim not in self._statics:
            self._statics[dim] = self._static(dim)
        return self._statics[dim]

    def _static(self, dim: str) -> pd.DataFrame | None:
        rel = self.rel
        if dim not in rel.columns:
            return None
        others = [
            c for c in rel.columns if c not in (dim, SCENARIO, "attribute", "value")
        ]
        scenario = col(SCENARIO) if SCENARIO in rel.columns else lit(None)
        static = ex_all([lit(True), *(col(c).isnull() for c in others)])
        keyed = rel.filter(col(dim).isnotnull()).project(
            col(dim).cast(sqltypes.VARCHAR).alias(ENTITY),
            scenario.cast(sqltypes.VARCHAR).alias(SCENARIO),
            col("value"),
            static.alias("static"),
        )
        return keyed.aggregate(
            [
                *map(col, [ENTITY, SCENARIO]),
                fn.any_value(col("value")).alias("value"),
                fn.bool_and(col("static")).alias("static"),
            ]
        ).df()


def _dim_of(ctype: str) -> str:
    """The dimension `ctype`'s members are labels of: `entity`, or their own (`_AXIS_TYPES`)."""
    return _AXIS_TYPES.get(ctype, ENTITY)


def _static_dims(name: str, over: str) -> frozenset[str]:
    """The dimensions of attribute `name` over `over`, less `snapshot`.

    `scenario` is among them unless PyPSA keeps `name` the same in every
    scenario (`_SCENARIO_INVARIANT`).
    """
    return frozenset({over} if name in _SCENARIO_INVARIANT else {over, SCENARIO})


def _keyed_as_entity(rel: DuckDBPyRelation, dim: str) -> DuckDBPyRelation:
    """`rel` with its `dim` column named `entity`, the key PyPSA's frames are built on."""
    if dim == ENTITY:
        return rel
    return rel.project(
        *(col(c).alias(ENTITY) if c == dim else col(c) for c in rel.columns)
    )


def _none_for_empty(frame: pd.DataFrame, names: Iterable[str]) -> pd.DataFrame:
    """`frame` with an empty value of each of `names` in `_EMPTY_IS_NONE`, PyPSA's "none", as NULL: it names no label."""
    empty = {n: frame[n].where(frame[n] != "", None) for n in _EMPTY_IS_NONE & {*names}}
    return frame.assign(**empty)


def _empty_for_none(rel: DuckDBPyRelation) -> DuckDBPyRelation:
    """`rel` with a NULL in a column of `_EMPTY_IS_NONE` as PyPSA's `""`, the inverse of `_none_for_empty`."""
    return rel.project(
        *(
            coalesce(col(c), lit("")).alias(c) if c in _EMPTY_IS_NONE else col(c)
            for c in rel.columns
        )
    )


def _colliding_names(n: pypsa.Network) -> frozenset[str]:
    """Names more than one component type claims, read off the `name` level of a stochastic index.

    Notes
    -----
    - [a label is unique within its dimension](https://energy-models.github.io/datarecord/reference/format/#labels)
    """
    seen: dict[str, str] = {}
    clashing: set[str] = set()
    for c in n.components:
        if not _as_entities(c):
            continue
        for value in _names(_own_static(c).index):
            name = str(value)
            if seen.setdefault(name, c.name) != c.name:
                clashing.add(name)
    return frozenset(clashing)


def _refuse_stray_series(n: pypsa.Network) -> None:
    """Refuse a dynamic frame with a column its type's static index lacks.

    Only the labels are compared, never the values, through the static
    index's hash table, which pandas builds once per type. A column's key is
    `(scenario, name)` on a stochastic network, as is the static index's.

    Raises
    ------
    ValueError
        At the first such frame, naming its type, attribute and columns.
    """
    for c in n.components:
        for attr, wide in c.dynamic.items():
            stray = wide.columns[c.static.index.get_indexer(wide.columns) < 0]
            if not stray.empty:
                msg = (
                    f"{c.name} `{attr}` has series for {stray.tolist()}, "
                    f"which are no {c.name} components"
                )
                raise ValueError(msg)


def _custom_names(c: pypsa.Components) -> list[str]:
    """`c`'s static columns PyPSA's registry has no entry for, but `_DERIVED`."""
    derived = _DERIVED.get(c.name, frozenset())
    return [
        name
        for name in c.static.columns
        if name not in c.defaults.index and name not in derived
    ]


@dataclass(frozen=True)
class _Custom:
    """A network's custom static columns, as the schema declares them.

    A text column, one that as an attribute would hold one name over two
    dimensions, or any column of a `_CATALOG_TYPES` type, is a property of its
    type's dimension; any other an attribute over it.

    Notes
    -----
    - [custom columns](https://energy-models.github.io/datarecord/reference/tools/#custom-columns)
    """

    #: Exported type -> its custom columns and their dtypes.
    columns: dict[str, dict[str, str]]
    #: Dimension -> its custom properties and their dtypes.
    properties: dict[str, dict[str, str]]
    #: The custom attributes, each over its type's dimension.
    attributes: dict[str, AttributeSpec]

    @classmethod
    def of(cls, n: pypsa.Network) -> _Custom:
        """Place `n`'s custom columns.

        Raises
        ------
        ValueError
            If types of one dimension carry a custom property with different dtypes,
            a custom column is named like a shape's geometry (`shape_`) or a
            dimension of the record's rows (`_ROW_DIMS`), or a Shape carries one.
        """
        columns: dict[str, dict[str, str]] = {}
        for c in n.components:
            if not (_exported(c) and (names := _custom_names(c))):
                continue
            geometric = [name for name in names if name.startswith(_SHAPE_PREFIX)]
            if c.name == _SHAPE or geometric:
                msg = (
                    f"The custom columns {geometric or names} of {c.name} have no "
                    f"place: a shape is the property `{_SHAPE_PREFIX}{{type}}` of the "
                    "label it outlines, so a Shape takes PyPSA's columns alone and "
                    f"no other column is named `{_SHAPE_PREFIX}...`"
                )
                raise ValueError(msg)
            clashing = sorted(_ROW_DIMS.intersection(names))
            if clashing:
                msg = (
                    f"The custom columns {clashing} of {c.name} have no place: "
                    f"{sorted(_ROW_DIMS)} are dimensions of a record's rows, so no property or "
                    "attribute is named like one"
                )
                raise ValueError(msg)
            static = _own_static(c)
            columns[c.name] = {name: _column_dtype(static[name]) for name in names}
        declared = _registry().schema.attributes
        dims: dict[str, set[str]] = {}
        for ctype, typed in columns.items():
            for name in typed:
                dims.setdefault(name, set()).add(_dim_of(ctype))
        placed = {
            (_dim_of(ctype), name)
            for ctype, typed in columns.items()
            for name, dtype in typed.items()
            if dtype == "str"
            or ctype in _CATALOG_TYPES
            or len(dims[name]) > 1
            or (
                name in declared
                and declared[name].dims != _static_dims(name, _dim_of(ctype))
            )
        }
        carried: dict[tuple[str, str], dict[str, str]] = {}
        attributes: dict[str, AttributeSpec] = {}
        for ctype, typed in columns.items():
            dim = _dim_of(ctype)
            for name, dtype in typed.items():
                if (dim, name) in placed:
                    carried.setdefault((dim, name), {})[ctype] = dtype
                else:
                    attributes.setdefault(
                        name, AttributeSpec(dtype=dtype, dims=_static_dims(name, dim))
                    )
        properties: dict[str, dict[str, str]] = {}
        for (dim, name), by_type in carried.items():
            if len(set(by_type.values())) > 1:
                msg = (
                    f"The custom column `{name}` is a property of `{dim}` with "
                    f"one dtype, but its types carry it as {by_type}"
                )
                raise ValueError(msg)
            properties.setdefault(dim, {})[name] = next(iter(by_type.values()))
        return cls(columns, properties, attributes)


def _outlined(n: pypsa.Network, con: DuckDBPyConnection) -> dict[str, pd.DataFrame]:
    """`n`'s shapes as the properties of the labels they outline, by dimension: each label and its `shape_{type}` geometries as WKT, in network order.

    A shape's `component` names its dimension: a PyPSA type its dimension (`_dim_of`),
    any other a dimension of its own, its labels the shapes' `idx`.

    Raises
    ------
    ValueError
        If a shape lacks `component`, `idx` or `type`, two share `(component,
        idx, type)`, one on a PyPSA type names no member the network writes, or
        one names a dimension PyPSA's schema declares as a dimension of its own.

    Notes
    -----
    - [geometry](https://energy-models.github.io/datarecord/reference/tools/#geometry)
    """
    static = _own_static(n.c[_SHAPE])
    keys = ["component", "idx", "type"]
    wkt = pd.DataFrame(static[keys]).assign(geometry=static.geometry.to_wkt())
    frame = _unscoped(wkt.reset_index(), ["name"], _SHAPE, con)
    frame[keys] = frame[keys].replace("", None)
    lacking = frame[frame[keys].isna().any(axis=1)]
    if len(lacking):
        msg = (
            f"Shapes {lacking['name'].tolist()} lack a `component`, `idx` or "
            "`type`: a "
            "shape is the property `shape_{type}` of label `idx` of the dimension its "
            "`component` names"
        )
        raise ValueError(msg)
    twice = frame[frame.duplicated(keys, keep=False)]
    if len(twice):
        msg = (
            f"Shapes {twice['name'].tolist()} share a `(component, idx, type)`: a "
            "label holds one value of the property `shape_{type}`"
        )
        raise ValueError(msg)
    pypsa_types = n.all_components - {_SHAPE}
    declared = _registry().schema.dimensions
    dims = {}
    for component, rows in frame.groupby("component", sort=False):
        if component in pypsa_types:
            members = set(_names(_own_static(n.c[component]).index))
            unknown = sorted(set(rows["idx"]) - members)
            if unknown:
                msg = (
                    f"Shapes on {component} name {unknown}, no {component} the "
                    "network writes, PyPSA's standard types and carriers it does "
                    "not list aside: a shape is a property of the label its `idx` "
                    "names"
                )
                raise ValueError(msg)
        elif component in declared:
            msg = (
                f"Shapes name `component` {component!r}, a dimension PyPSA's schema "
                "declares: a `component` that is no PyPSA type names a dimension of its own"
            )
            raise ValueError(msg)
        dims[component] = _dim_of(component) if component in pypsa_types else component
    frame["dim"] = frame["component"].map(dims)
    outlined = {}
    for dim, rows in frame.groupby("dim", sort=False):
        wide = rows.pivot(index="idx", columns="type", values="geometry")
        wide = wide.reindex(index=rows["idx"].unique(), columns=rows["type"].unique())
        wide.columns = [f"{_SHAPE_PREFIX}{t}" for t in wide.columns]
        outlined[str(dim)] = wide.rename_axis(dim).reset_index()
    return outlined


#: `pandas.api.types.infer_dtype` -> the mathspec dtype stored, `str` for anything unlisted.
_INFERRED = {
    "boolean": "bool",
    "integer": "int",
    "floating": "float",
    "mixed-integer-float": "float",
}


def _column_dtype(values: pd.Series) -> str:
    """Return the mathspec dtype to declare a custom static column with, by its non-null values: `str` unless they are bool, int or float."""
    return _INFERRED.get(pd.api.types.infer_dtype(values, skipna=True), "str")


#: A mathspec dtype -> the pandas dtype holding it with a null, `str` kept as `object`.
_PRESENTED = {"bool": "boolean", "int": "Int64", "float": "float64"}


def _cast_column(values: pd.Series) -> pd.Series:
    """`values` as the dtype `_column_dtype` declares them with, a null kept null."""
    dtype = _column_dtype(values)
    if dtype == "str":
        return values.where(values.isna(), values.astype(str))
    return values.astype(_PRESENTED[dtype])


# TODO(pypsa): every function below, up to `_new_network`, ports a method that
# only exists on PyPSA's unreleased data-records branch. Delete the ported copy
# and call the real method once a PyPSA release carries it.


def _apply_snapshots_import(n: pypsa.Network, df: pd.DataFrame) -> None:
    """Set snapshots and snapshot weightings from an imported axis table.

    Ported from `pypsa.Network._apply_snapshots_import` (unreleased).
    """
    snapshot_levels = {"period", "timestep", "snapshot"}.intersection(df.columns)
    if snapshot_levels:
        df = df.set_index(sorted(snapshot_levels))
    n.set_snapshots(df.index)

    cols = ["objective", "stores", "generators"]
    if not df.columns.intersection(cols).empty:
        existing_cols = [c for c in cols if c in df.columns]
        n.snapshot_weightings = df.reindex(index=n.snapshots, columns=existing_cols)
    elif "weightings" in df.columns:
        n.snapshot_weightings = df["weightings"].reindex(n.snapshots)


def _broadcast_standard_types(n: pypsa.Network) -> None:
    """Broadcast standard-type static tables across scenarios after import.

    Ported from `pypsa.Network._broadcast_standard_types` (unreleased).
    """
    for component in n.standard_type_components:
        comp = n.components[component]
        if n.has_scenarios and not isinstance(comp.static.index, pd.MultiIndex):
            comp.static = pd.concat(
                dict.fromkeys(n.scenarios, comp.static), names=["scenario"]
            )


def _collect_network_attributes(n: pypsa.Network) -> dict[str, Any]:
    """The serializable scalar network attributes (incl. `name`, `pypsa_version`).

    Ported from `pypsa.Network._collect_network_attributes` (unreleased),
    less `srid`, which the CRS in the schema's `meta` carries.
    """
    numpy_types = tuple(np.sctypeDict.values())
    allowed_types = (float, int, bool, str)
    skip_attrs = {
        "component_attrs",
        "df",
        "pnl",
        "static",
        "dynamic",
        "iterate_components",
        "_name",
        "_pypsa_version",
        "srid",
    }

    attrs: dict[str, Any] = {}
    for attr in dir(n):
        if attr.startswith("__") or attr in skip_attrs:
            continue
        # Skip read-only properties (except pypsa_version) without invoking
        # their getters, which may emit warnings (e.g. model, objective).
        prop = getattr(type(n), attr, None)
        if isinstance(prop, property) and prop.fset is None and attr != "pypsa_version":
            continue
        with warnings.catch_warnings():
            warnings.filterwarnings(
                "ignore",
                message=r".*component_attrs is deprecated as of 1\.0.*",
                category=DeprecationWarning,
            )
            warnings.filterwarnings(
                "ignore",
                message=r".*the API for how to access components data has changed.*",
                category=DeprecationWarning,
            )
            value = getattr(n, attr)
        if isinstance(value, numpy_types):
            attrs[attr] = value.item()
        elif isinstance(value, allowed_types):
            attrs[attr] = value
    return attrs


def _apply_network_attributes(n: pypsa.Network, attrs: dict[str, Any]) -> None:
    """Apply scalar network attributes read back from a record.

    Ported from `pypsa.Network._apply_network_attributes` (unreleased), less
    its version-compat warnings and PyPI update check.
    """
    attrs = dict(attrs)
    name = attrs.pop("name", None)
    if name is not None:
        n.name = name
    attrs.pop("pypsa_version", None)
    for attr, value in attrs.items():
        if attr in ("model", "objective", "objective_constant"):
            setattr(n, f"_{attr}", value)
        else:
            setattr(n, attr, value)


def _new_network(record: RecordLike, shape: NetworkShape) -> pypsa.Network:
    """An empty network with the record's axes established, which `PyPSATool.plan` reads the plan's axes off."""
    import pypsa

    schema = record.schema
    n = pypsa.Network()
    _apply_network_attributes(n, schema.meta.get("attributes") or {})
    n.meta = schema.meta.get("meta") or {}
    crs = schema.meta.get("crs")
    if crs is not None:
        n.to_crs(crs)

    _apply_snapshots_import(n, shape.snapshot_levels)
    if shape.multiperiod:
        n.periods = shape.periods[PERIOD]
        n.investment_period_weightings = _weightings(
            record, PERIOD, n.investment_period_weightings
        )
    n.snapshot_weightings = _weightings(record, SNAPSHOT, n.snapshot_weightings)
    if shape.stochastic:
        scenarios = shape.scenarios[SCENARIO].astype(str)
        # Not `_scenarios_data`: `set_scenarios` gives the empty frames their `scenario` level.
        n.set_scenarios(_scenario_weights(record, scenarios))
    return n


def _weightings(record: RecordLike, dim: str, table: pd.DataFrame) -> pd.DataFrame:
    """`table`, PyPSA's weightings of `dim` by label, with each one `record` stores in place.

    A multi-dimension's label is matched by its fields, as PyPSA's index levels.

    Notes
    -----
    - [the broadcast rule](https://energy-models.github.io/datarecord/reference/data-model/#the-broadcast-rule)
    """
    restored = table.copy()
    labels = {dim: record.dimensions[dim]}
    overstated = Flags(frozenset({dim}), frozenset({dim}))
    for attribute, weighting in _WEIGHTINGS.items():
        frame = record.attributes.get(attribute)
        if weighting.dim != dim or frame is None:
            continue
        rows = settle(frame, labels, overstated, filter=False)
        rows = unpacked(record.schema, dim, rows.project(col(dim), col("value"))).df()
        keys = [c for c in rows.columns if c != "value"]
        values = rows.set_index(keys)["value"].reindex(table.index)
        restored[weighting.column] = values.fillna(table[weighting.column])
    return restored


def _as_series(c: pypsa.Components, attr: str, wide: pd.DataFrame) -> pd.DataFrame:
    """`wide` as `Network._import_series_from_df` leaves `c.dynamic[attr]` on a fresh network.

    An attribute PyPSA keeps no static column of takes every component's
    column, at its default where `wide` has none. Assigned directly, as that
    method's `.loc` write goes column by column on a `(scenario, name)` index.
    """
    defaults = c.defaults
    if attr not in defaults.index or defaults.at[attr, "static"]:
        return wide
    return wide.reindex(columns=c.static.index, fill_value=defaults.at[attr, "default"])


def _imported(n: pypsa.Network, frame: pd.DataFrame, ctype: str) -> None:
    """Import `frame` as `ctype`'s static frame of `n`, once.

    A row named as one of PyPSA's standard types is left out, so the
    library's values that `skeleton` placed stand.

    Raises
    ------
    ValueError
        If two rows of `frame` share a key, or `n` holds one of them already.

    Notes
    -----
    - [building a plan step by step](https://energy-models.github.io/datarecord/reference/tools/#building-a-plan-step-by-step)
    """
    if frame.index.has_duplicates:
        shared = frame.index[frame.index.duplicated()].unique().tolist()
        msg = (
            f"`add_static(n, {ctype!r})` finds {shared} in more than one row of "
            f"`members`; give each member one row ({_STEPS})"
        )
        raise ValueError(msg)
    c = n.c[ctype]
    if c.standard_types is not None:
        frame = frame[~frame.index.get_level_values(-1).isin(c.standard_types.index)]
    if frame.index.isin(c.static.index).any():
        msg = (
            f"`add_static(n, {ctype!r})` adds members `n` holds already; "
            f"add each type's statics to a network once ({_STEPS})"
        )
        raise ValueError(msg)
    n._import_components_from_df(frame, ctype)


def _shape_frame(record: RecordLike) -> pd.DataFrame | None:
    """A shape per value of each `shape_{type}` property (`_shape_properties`), named `"{component} {idx} {type}"`, its geometry as WKT; `None` where there is none.

    Its `component` is its dimension's PyPSA type, an entity's `ctype`, or the
    name of a dimension shapes made.

    Notes
    -----
    - [geometry](https://energy-models.github.io/datarecord/reference/tools/#geometry)
    """
    schema = record.schema
    shapes = []
    for dim in schema.properties:
        outlines = _shape_properties(schema, dim)
        frame = record.properties.get(dim)
        if not outlines or frame is None:
            continue
        keys = [ENTITY, CTYPE] if dim == ENTITY else [dim]
        held = frame.project(*map(col, [*keys, *outlines])).df()
        long = held.melt(id_vars=keys, var_name="type", value_name="geometry")
        long = long.dropna(subset=["geometry"])
        component = long[CTYPE] if dim == ENTITY else _TYPE_OF.get(dim, dim)
        shapes.append(
            pd.DataFrame(
                {
                    "component": component,
                    "idx": long[dim].astype(str),
                    "type": long["type"].str.removeprefix(_SHAPE_PREFIX),
                    "geometry": long["geometry"],
                }
            )
        )
    if not shapes:
        return None
    static = pd.concat(shapes, ignore_index=True)
    name = static["component"] + " " + static["idx"] + " " + static["type"]
    return static.set_axis(pd.Index(name, name="name"))


def _add_shapes(n: pypsa.Network, shapes: pd.DataFrame) -> None:
    """Add `shapes` (`_shape_frame`) to `n`, their geometry in the network's CRS, in every scenario."""
    static = shapes.assign(geometry=_from_wkt(shapes["geometry"], n.crs))
    if n.has_scenarios:
        static = pd.concat(dict.fromkeys(n.scenarios, static), names=[SCENARIO])
    _imported(n, static, _SHAPE)


# -- results -----------------------------------------------------------------


def _attach_sub_networks(n: pypsa.Network) -> None:
    """Give each SubNetwork row its `obj`, the `_DERIVED` column PyPSA's topology code reads on every row."""
    import pypsa

    static = n.c.SubNetwork.static
    static["obj"] = [pypsa.SubNetwork(n, name) for name in static.index]


def _output_attributes(c: pypsa.Components) -> frozenset[str]:
    """`c`'s result attributes by `defaults["status"]`, read off `c` for a network's extra ports (`p2`)."""
    defaults = c.defaults
    is_output = defaults["status"].astype(str).str.startswith("Output")
    return frozenset(defaults.index[is_output])


_DERIVED: dict[str, frozenset[str]] = {
    "Bus": frozenset({"p", "q", "control", "generator", "sub_network"}),
    "Line": frozenset({"v_nom"}),
    "ShuntImpedance": frozenset({"v_nom"}),
    "SubNetwork": frozenset({"obj"}),
}
"""Columns not written, by type: PyPSA derives each from what is written."""

_INTERNAL_RESULTS: dict[str, str] = {"p": "p_internal"}
"""A result at no port, renamed off the per-port result whose name it shares (`Link.p`)."""

_INTERNAL_COLUMNS: dict[str, str] = {
    name: attr for attr, name in _INTERNAL_RESULTS.items()
}
"""`_INTERNAL_RESULTS` back to PyPSA's names."""


def _result_attributes(c: pypsa.Components, inputs: Container[str]) -> dict[str, str]:
    """`c`'s PyPSA outputs -> the result each lands in, the rule schema and frames share.

    A per-port output lands in its stem, any other keeps PyPSA's name but for
    `_INTERNAL_RESULTS`. Dropped: `name`, `_DERIVED`, and any named in
    `inputs`, since PyPSA registers some names as an input on another type.

    Notes
    -----
    - [ports](https://energy-models.github.io/datarecord/reference/tools/#ports)
    - [writing results](https://energy-models.github.io/datarecord/reference/tools/#writing-results)
    - [results on connections](https://energy-models.github.io/datarecord/reference/tools/#results-on-connections)
    """
    per_port = _port_stems(c)
    derived = _DERIVED.get(c.name, frozenset())
    results = {}
    for attr in _output_attributes(c):
        if attr == "name" or attr in derived:
            continue
        name = per_port.get(attr) or _INTERNAL_RESULTS.get(attr, attr)
        if name not in inputs:
            results[attr] = name
    return results


def _collection_members(
    model: pypsa.NetworkCollection, base: RecordLike | None
) -> dict[Any, pypsa.Network]:
    """`model`'s members by their label of the dimension its index names, each checked against what the dimension asks of it.

    Raises
    ------
    ValueError
        If `model` is indexed by more than one level, its index names a dimension
        of the PyPSA schema other than `period`, the collection is written
        over a `base` with a dimension of its own other than its index's, or a
        member of a `period` collection is stochastic or holds another
        investment period than its label.

    Notes
    -----
    - [a collection](https://energy-models.github.io/datarecord/reference/tools/#a-collection)
    """
    if model.index.nlevels != 1:
        msg = (
            "A `NetworkCollection` is written with one index level, named for "
            f"the dimension its labels are of, not with {list(model.index.names)}"
        )
        raise ValueError(msg)
    dim = model.index.name
    if dim in _registry().schema.dimensions.keys() - {PERIOD}:
        msg = (
            f"A collection's index names {dim!r}, a dimension the PyPSA schema "
            "declares: it is `period` or a dimension of its own, and a stochastic "
            "network holds its scenarios itself"
        )
        raise ValueError(msg)
    own = [] if base is None else _own_dims(_root(base).schema)
    if set(own) - {dim}:
        msg = (
            f"A collection over `{dim}` is written over a `base` with a dimension of "
            f"its own, {own}: a record has one, since collections do not nest"
        )
        raise ValueError(msg)
    members = dict(zip(model.index, model.networks, strict=True))
    if dim != PERIOD:
        return members
    for label, m in members.items():
        if m.has_scenarios:
            msg = f"The network of period {label!r} is stochastic"
            raise ValueError(msg)
        if list(m.investment_periods) != [label]:
            msg = (
                f"The network of period {label!r} has investment periods "
                f"{list(m.investment_periods)}, not [{label!r}]"
            )
            raise ValueError(msg)
    return members


def _require_base(results_only: bool, base: RecordLike | None) -> None:
    """Refuse results without the `base` they are written over.

    Raises
    ------
    ValueError
        If `base` is missing with `results_only`.
    """
    if results_only and base is None:
        msg = (
            "`to_datarecord` takes `base` with `results_only=True`: a results "
            "layer is written over the record the network was built from"
        )
        raise ValueError(msg)


def _member_base(base: RecordLike | None, dim: str, label: Any) -> RecordLike | None:
    """`base` at `label` of `dim`, where that is a dimension of its own, so each member restates its label's results alone; else `base` as it is."""
    if base is None or dim not in _own_dims(base.schema):
        return base
    return select(base, **{dim: label})


def _alike(members: Mapping[Any, pypsa.Network], by: str) -> None:
    """Refuse a member holding other snapshots or components than the first: it would read their defaults."""
    (first, reference), *rest = members.items()
    for label, m in rest:
        if not m.snapshots.equals(reference.snapshots):
            apart = reference.snapshots.symmetric_difference(m.snapshots)
            held = list(apart[:3]) if len(apart) else "the same, reordered"
            msg = (
                f"The network of {by} {label!r} holds other snapshots than that "
                f"of {by} {first!r}: {held}"
            )
            raise ValueError(msg)
        for c in reference.components:
            if c.name == "SubNetwork":
                continue
            apart = _own_static(c).index.symmetric_difference(
                _own_static(m.c[c.name]).index
            )
            if len(apart) > 0:
                msg = (
                    f"The network of {by} {label!r} holds other {c.name} than "
                    f"that of {by} {first!r}: {list(apart)}"
                )
                raise ValueError(msg)


def _clash(rel: DuckDBPyRelation) -> Expression:
    """The aggregate over rows of `rel` at one label, true where their `value`s clash.

    Floats agree within `_RTOL` and `_ATOL` of their largest magnitude, an
    infinity only with one of its sign, any other type where equal; missing
    clashes with held.
    """
    value = col("value")
    unequal = value.n_unique() > lit(1)
    if rel.types[rel.columns.index("value")] in _FLOATS:
        spread = fn.max(value) - fn.min(value)
        tolerance = lit(_ATOL) + lit(_RTOL) * fn.max(fn.abs(value))
        unequal &= fn.bool_or(fn.isinf(value)) | (spread > tolerance)
    held = fn.count(value)
    return ((lit(0) < held) & (held < fn.count())) | unequal


def _agreed(
    what: str,
    attr: str,
    values: Mapping[Any, pd.Series],
    by: str,
    con: DuckDBPyConnection,
    across: str = "the members holding it",
) -> pd.Series:
    """One value per label, from each member's `values` that holds it, in the order first held.

    Parameters
    ----------
    values
        Per member label of `by`, its values by label, on one or more index levels.
    across
        What the refusal names the value as one across.

    Raises
    ------
    ValueError
        If two members hold values for one label that do not agree (`_clash`).
    """
    long = pd.concat(values, names=[by])
    keys = list(range(1, long.index.nlevels))
    group = long.groupby(level=keys, sort=False, dropna=False).ngroup().to_numpy()
    rel = con.from_df(pd.DataFrame({"g": group, "value": long.to_numpy()}))
    clashing = rel.group_by(col("g")).agg(_clash(rel).alias("clash"))
    [(first,)] = clashing.filter(col("clash")).aggregate([fn.min(col("g"))]).fetchall()
    if first is not None:
        label, held = _first_apart(long, group == first)
        name = label[0] if len(label) == 1 else label
        msg = (
            f"{what} {name!r} has `{attr}` {held} by {by}: a value that does not "
            f"vary over `{by}` is one across {across}"
        )
        raise ValueError(msg)
    return long.groupby(level=keys, sort=False).first()


def _first_apart(long: pd.Series, apart: np.ndarray) -> tuple[tuple, dict[Any, Any]]:
    """The label of `long`'s rows `apart` marks, and each member's value there."""
    values = long[apart]
    return values.index[0][1:], {key[0]: value for key, value in values.items()}


def _ordered_union(what: str, indexes: Mapping[Any, pd.Index], by: str) -> pd.Index:
    """Every member's labels in one order: the first member's, each later one's new labels after.

    Raises
    ------
    ValueError
        If a member orders the labels it shares with the members before it
        otherwise than they do.

    Notes
    -----
    - [axis order](https://energy-models.github.io/datarecord/reference/data-model/#dimensions-and-labels)
    """
    union = next(iter(indexes.values()))[:0]
    for label, index in indexes.items():
        shared = index[index.isin(union)]
        before = union[union.isin(index)]
        if not shared.equals(before):
            msg = (
                f"The network of {by} {label!r} orders `{what}` as "
                f"{list(shared)}, the members before it as {list(before)}"
            )
            raise ValueError(msg)
        union = union.append(index[~index.isin(union)])
    return union


def _merge(
    merged: pypsa.Network,
    members: Mapping[Any, pypsa.Network],
    names: Callable[[pypsa.Components], Iterable[str]],
    con: DuckDBPyConnection,
) -> None:
    """Replace each of `names` on `merged` with the `members`' values, then number its SubNetworks.

    A series is each member's at its snapshots, a static value the agreed one
    of the members holding it active in their period (`_live`), else of
    those holding it, anything no member holds PyPSA's default.
    `sub_network` is `merged`'s own topology.

    Notes
    -----
    - [a collection](https://energy-models.github.io/datarecord/reference/tools/#a-collection)
    """
    for c in merged.components:
        if not _exported(c) or c.name == "SubNetwork":
            continue
        parts = {p: m.c[c.name] for p, m in members.items()}
        live = {p: _live(part, [p]) for p, part in parts.items()}
        for attr in set(names(c)) - {SUB_NETWORK} - _DERIVED.get(c.name, set()):
            default = c.defaults["default"].get(attr)
            frames = {
                p: part.dynamic[attr]
                for p, part in parts.items()
                if attr in part.dynamic
            }
            named = pd.Index([]).append([f.columns for f in frames.values()])
            series = c.static.index[c.static.index.isin(named)]
            if attr in c.static.columns:
                held = {
                    p: part.static[attr].drop(series, errors="ignore")
                    for p, part in parts.items()
                    if attr in part.static.columns
                }
                active = {p: v[v.index.isin(live[p])] for p, v in held.items()}
                values = _agreed(c.name, attr, active, PERIOD, con)
                idle = {
                    p: v.drop(values.index, errors="ignore") for p, v in held.items()
                }
                values = pd.concat([values, _agreed(c.name, attr, idle, PERIOD, con)])
                c.static[attr] = values.reindex(c.static.index, fill_value=default)
            if len(series) > 0:
                wide = [
                    _dense(part, attr, frames[p], series)
                    for p, part in parts.items()
                    if p in frames
                ]
                c.dynamic[attr] = pd.concat(wide).reindex(
                    merged.snapshots, fill_value=default
                )
    if any(not m.sub_networks.empty for m in members.values()):
        merged.determine_network_topology(skip_isolated_buses=True)


def _dense(
    part: pypsa.Components, attr: str, frame: pd.DataFrame, columns: pd.Index
) -> pd.DataFrame:
    """`frame`, one member's series of `attr`, over `columns`: an entity it holds no series of at its static value, one it lacks at NaN."""
    held = columns[columns.isin(part.static.index)]
    wide = frame.reindex(columns=held)
    if attr in part.static.columns:
        wide = wide.fillna(part.static[attr].reindex(held))
    return wide.reindex(columns=columns)


def _over_periods(
    members: Mapping[Any, pypsa.Network], results_only: bool, con: DuckDBPyConnection
) -> pypsa.Network:
    """The multi-period network holding every member's period, its axes and components the union of theirs (`_merge`).

    Its network attributes, `meta` and CRS are the first member's. With
    `results_only` only the results are merged, the rest the first holder's.

    Notes
    -----
    - [a collection](https://energy-models.github.io/datarecord/reference/tools/#a-collection)
    """
    import pypsa

    first, *rest = members.values()
    merged = pypsa.Network()
    _apply_network_attributes(merged, _collect_network_attributes(first))
    merged.meta = dict(first.meta)
    merged.to_crs(first.crs)
    merged.set_snapshots(
        first.snapshots.append([m.snapshots for m in rest]).set_names(
            [PERIOD, TIMESTEP]
        )
    )
    merged.snapshot_weightings = pd.concat(
        [m.snapshot_weightings for m in members.values()]
    ).set_axis(merged.snapshots)
    merged.investment_period_weightings = pd.concat(
        [m.investment_period_weightings for m in members.values()]
    )
    held: dict[str, dict[Any, pd.DataFrame]] = {}
    for p, m in members.items():
        for c in m.components:
            if _exported(c) and c.name != "SubNetwork":
                held.setdefault(c.name, {})[p] = c.static
    for ctype, statics in held.items():
        names = _ordered_union(
            ctype, {p: static.index for p, static in statics.items()}, PERIOD
        )
        static = pd.concat(statics.values())
        merged.c[ctype].static = static[~static.index.duplicated()].reindex(names)
    inputs = _registry().inputs
    _merge(
        merged,
        members,
        lambda c: (
            _result_attributes(c, inputs)
            if results_only
            else {
                attr
                for m in members.values()
                for attr in [*m.c[c.name].static.columns, *m.c[c.name].dynamic]
            }
        ),
        con,
    )
    for ctype, statics in held.items():
        _retire(merged.c[ctype], statics, list(members))
    return merged


def _retire(
    c: pypsa.Components, statics: Mapping[Any, pd.DataFrame], periods: list[Any]
) -> None:
    """End the `lifetime` of each asset of `c` at the first of `periods` whose member, of `statics`, lacks it after one held it.

    Raises
    ------
    ValueError
        If an asset is held again in a period after one lacking it.
    """
    static = c.static
    if not {*_ACTIVE_FALLBACK} <= set(static.columns):
        return
    present = pd.DataFrame(
        {
            p: static.index.isin(statics[p].index) if p in statics else False
            for p in periods
        },
        index=static.index,
    )
    gone = (present.cummax(axis=1) & ~present).cummax(axis=1)
    returned = (gone & present).any(axis=1)
    if returned.any():
        name = returned.index[returned][0]
        msg = (
            f"{c.name} {name!r} is held in periods "
            f"{present.columns[present.loc[name]].tolist()}, not in each between: "
            "a retired asset is not held again"
        )
        raise ValueError(msg)
    retired = gone.any(axis=1)
    end = gone[retired].idxmax(axis=1) - static.loc[retired, "build_year"]
    static.loc[retired, "lifetime"] = np.minimum(static.loc[retired, "lifetime"], end)


# -- network -> layer ---------------------------------------------------------

_PORT_SUFFIX = re.compile(r"(.+?)(\d+)")


@dataclass(frozen=True)
class _PortTable:
    """How PyPSA names one type's per-port columns, read once from its registry.

    Notes
    -----
    - [ports](https://energy-models.github.io/datarecord/reference/tools/#ports)
    """

    #: The type's attribute names in PyPSA's bare registry.
    registered: frozenset[str]
    #: Whether the type attaches at one bus, by its category: a Generator, Load, Store, StorageUnit or ShuntImpedance.
    one_port: bool
    #: The ports the registry declares a bus at: `0` of a one-port type, `0` and `1` of a branch, none of a GlobalConstraint, whose `bus` is no port but a property of `global_constraint`.
    ports: frozenset[int]
    #: Whether the type takes ports beyond `ports`, as a Link's or Process's `bus2`.
    extends: bool
    #: The stems named bare at port `1`, a Link's `efficiency`, `delay` and `cyclic_delay`.
    unsuffixed: frozenset[str]
    #: The stems the registry suffixes with a port of `ports`, and `unsuffixed`; none of a one-port type.
    stems: frozenset[str]

    def takes(self, port: int) -> bool:
        """Whether the type attaches at `port`."""
        return self.extends or port in self.ports

    def column(self, stem: str, port: int) -> str:
        """PyPSA's name for `stem` at `port`: `bus`, `p`, `bus0`, `p1`, `efficiency`, `efficiency2`, ..."""
        if self.one_port or (port == 1 and stem in self.unsuffixed):
            return stem
        return f"{stem}{port}"

    def carries(self, stem: str, port: int) -> bool:
        """Whether PyPSA has a `stem` column at `port`: one it declares, or any at a port beyond `ports`."""
        if not self.takes(port):
            return False
        return port not in self.ports or self.column(stem, port) in self.registered

    def ports_of(self, c: pypsa.Components) -> list[int]:
        """`c`'s ports the type takes as `port` labels, a one-port type's `""` as `0`."""
        return [port for port in (int(p or 0) for p in c.ports) if self.takes(port)]

    def buses(self, c: pypsa.Components) -> dict[int, str]:
        """`c`'s bus column at each of its ports (`ports_of`)."""
        return {port: self.column(BUS, port) for port in self.ports_of(c)}


@cache
def _port_table(ctype: str) -> _PortTable:
    """`ctype`'s `_PortTable`, from PyPSA's `port_table` where PyPSA has one.

    A PyPSA without `port_table` keeps the stems a type names bare at port `1`
    on its component class, so `_registry_port_table` reads them from there.
    """
    from pypsa.components.types import get as get_component_type

    registered = frozenset(get_component_type(ctype).defaults.index)
    try:
        from pypsa.components import port_table
    except ImportError:
        return _registry_port_table(ctype, registered)
    table = port_table(ctype)
    return _PortTable(
        registered=registered,
        one_port=table.one_port,
        ports=frozenset(table.ports),
        extends=table.extends,
        unsuffixed=table.unsuffixed,
        stems=table.stems,
    )


# TODO(pypsa): delete `_registry_port_table` once every supported PyPSA release
# has `pypsa.components.port_table`.


def _registry_port_table(ctype: str, registered: frozenset[str]) -> _PortTable:
    """`ctype`'s `_PortTable`, from PyPSA's registry and component class."""
    from pypsa.components._types.mixin.multiports import _Multiport
    from pypsa.components.legacy import _CLASS_MAPPING
    from pypsa.components.types import get as get_component_type

    category = get_component_type(ctype).category
    one_port = category in {"controllable_one_port", "passive_one_port"}
    suffixed = [
        (stem, int(port))
        for attr in registered
        if (match := _PORT_SUFFIX.fullmatch(attr))
        for stem, port in [match.groups()]
    ]
    declared = frozenset(port for stem, port in suffixed if stem == BUS)
    cls: type = _CLASS_MAPPING[ctype]
    unsuffixed = frozenset(cls._unsuffixed_attrs if issubclass(cls, _Multiport) else ())
    return _PortTable(
        registered=registered,
        one_port=one_port,
        ports=frozenset({0}) if one_port else declared,
        extends=issubclass(cls, _Multiport),
        unsuffixed=unsuffixed,
        stems=unsuffixed | {stem for stem, port in suffixed if port in declared},
    )


@cache
def _per_port_stems() -> frozenset[str]:
    """Every attribute stem some PyPSA type carries once per port, inputs and results alike.

    Notes
    -----
    - [ports](https://energy-models.github.io/datarecord/reference/tools/#ports)
    """
    from pypsa.components.types import all_components

    return frozenset().union(
        *(_port_table(ctype.name).stems for ctype in all_components.values())
    )


def _at_port(ctype: str, column: str) -> tuple[str, int] | None:
    """`ctype`'s per-port `column` as its stem and port by PyPSA's registry, `None` where it is at no port.

    A port beyond a multiport type's registered ones, as a Link's
    `efficiency2`, is read off the name.
    """
    table = _port_table(ctype)
    stems = _per_port_stems()
    if table.one_port:
        return (column, 0) if column in stems & table.registered else None
    if column in table.unsuffixed:
        return column, 1
    match = _PORT_SUFFIX.fullmatch(column)
    if match is None or match[1] not in stems:
        return None
    stem, port = match[1], int(match[2])
    if table.carries(stem, port) and table.column(stem, port) == column:
        return stem, port
    return None


def _registered(ctype: str, column: str) -> pd.Series | None:
    """`ctype`'s registry row of `column`, `None` where PyPSA declares none.

    A port beyond a multiport type's registered ones takes the row of port
    1, as PyPSA extends its registry on import.
    """
    from pypsa.components.types import get as get_component_type

    defaults = get_component_type(ctype).defaults
    if column in defaults.index:
        return defaults.loc[column]
    at = _at_port(ctype, column)
    if at is None:
        return None
    return defaults.loc[_port_table(ctype).column(at[0], 1)]


def _from_wkt(values: pd.Series, crs: Any) -> pd.Series:
    """A WKT column as the GeoSeries PyPSA keeps, in `crs`."""
    import geopandas as gpd

    return gpd.GeoSeries.from_wkt(values, crs=crs)


# TODO(pypsa): `_drop_default_rows` and `_scalar_rows` below port helpers that
# only exist on PyPSA's unreleased data-records branch. Delete the ported copy
# and call the real one once a PyPSA release carries it.


def _drop_default_rows(rows: pd.DataFrame, default: Any) -> pd.DataFrame:
    """Remove scalar rows that just repeat the attribute's default value.

    Ported from `pypsa.components.array._drop_default_rows`.
    """
    if pd.isnull(default):
        return rows[rows["value"].notna()]
    return rows[rows["value"] != default]


def _scalar_rows(static: pd.Series, exclude: pd.Index) -> pd.DataFrame:
    """Build long rows from an attribute's static scalars, less their NULL `snapshot`.

    Ported from `pypsa.components.array.Components._scalar_rows`, built in one
    constructor: per-call pandas overhead dominated an export.
    """
    if len(exclude):
        static = static[~static.index.isin(exclude)]
    index = static.index
    stochastic = isinstance(index, pd.MultiIndex)
    return pd.DataFrame(
        {
            "entity": _names(index),
            "scenario": index.get_level_values(SCENARIO) if stochastic else np.nan,
            "value": static.array,
        }
    )


def _shared_across_scenarios(rows: pd.DataFrame) -> pd.DataFrame:
    """`rows` with an entity's per-scenario repeats of one value folded to a NULL scenario.

    Notes
    -----
    - [the broadcast rule](https://energy-models.github.io/datarecord/reference/data-model/#the-broadcast-rule)
    """
    if rows["scenario"].isna().all():
        return rows
    shared = rows.groupby("entity")["value"].transform("nunique", dropna=False).eq(1)
    folded = rows[shared].drop_duplicates("entity").assign(scenario=None)
    return pd.concat([folded, rows[~shared]], ignore_index=True)


# -- the plan ---------------------------------------------------------------


@dataclass(frozen=True, eq=False, repr=False)
class AttributePlan:
    """One PyPSA column of a `ComponentPlan`: its long rows, their flags, and the members with a series of it, where known.

    Attributes
    ----------
    rows
        A row carries `entity`, `scenario` where the network is stochastic,
        a column per level of `NetworkPlan.snapshots`, and `value`. A row
        NULL in every level is the member's static value, which overrides a
        `members` column of the name, and a row with every level set a value
        at its snapshot.
    flags
        The rows' flags, of which `NetworkPlan` reads whether `snapshot` is
        in `varies` and in `broadcast`.
    holders
        The members with a series of the column, as `NetworkPlan.holders`
        returns them, so `NetworkPlan.add_series` reads `rows` once. `None`
        where unknown, and `add_series` then reads `rows` twice: once for the
        members that hold a row, once to place the values. A callable
        returning them is called only where the plan needs them: in
        `add_series` and `NetworkPlan.holders` of the column.

    Notes
    -----
    - [transforming a plan](https://energy-models.github.io/datarecord/reference/tools/#transforming-a-plan)
    """

    rows: DuckDBPyRelation
    flags: Flags
    holders: pd.Index | Callable[[], pd.Index] | None = None


def _called(holders: pd.Index | Callable[[], pd.Index] | None) -> pd.Index | None:
    """`holders`, called where it is a callable."""
    return holders() if callable(holders) else holders


def _within(holders: pd.Index | Callable[[], pd.Index], listed: Index) -> pd.Index:
    """The entries of `holders`, called where it is a callable, that are members of `listed`."""
    held = holders() if callable(holders) else holders
    return held[held.isin(listed.index)]


def _trimmed(held: AttributePlan, listed: Index, keys: Sequence[str]) -> AttributePlan:
    """`held` of `listed`'s members alone: its rows, and its declared holders, filtered when the plan calls for them."""
    holders = None if held.holders is None else partial(_within, held.holders, listed)
    return AttributePlan(_of_members(held.rows, listed.rel, keys), held.flags, holders)


_SAME_ENTITY = col("m", ENTITY) == col("g", ENTITY)


def _strays(given: DuckDBPyRelation, members: DuckDBPyRelation) -> DuckDBPyRelation:
    """Each `entity` `given` names that no row of `members` holds, once."""
    return (
        given.set_alias("g")
        .join(members.set_alias("m"), _SAME_ENTITY, how="anti")
        .select(ENTITY)
        .distinct()
    )


def _kept(listed: Index, given: DuckDBPyRelation) -> DuckDBPyRelation:
    """`listed`'s members whose `entity` `given` names, in its order, `_pos` counted anew."""
    return (
        listed.rel.set_alias("m")
        .join(given.set_alias("g"), _SAME_ENTITY, how="semi")
        .project(
            *(col(c) for c in listed.rel.columns if c != "_pos"),
            row_number().over(order_by=[col("_pos")]).alias("_pos"),
        )
    )


@dataclass(frozen=True, eq=False, repr=False)
class ComponentPlan:
    """One component type of a `NetworkPlan`: its members and the long rows of each PyPSA column read from an attribute.

    Attributes
    ----------
    members
        A row per member, in the order `NetworkPlan.network` adds them:
        `entity`, the member's PyPSA name, `scenario` where the network is
        stochastic, and the static columns under PyPSA's names, each port's
        bus and per-port value among them (`bus0`, `efficiency2`).
    attributes
        PyPSA's column -> its `AttributePlan`.

    Notes
    -----
    - [transforming a plan](https://energy-models.github.io/datarecord/reference/tools/#transforming-a-plan)
    """

    members: DuckDBPyRelation
    attributes: Mapping[str, AttributePlan]


@dataclass(frozen=True)
class _PlanForm:
    """How `PyPSATool.plan` puts a record's relations in the form of a `ComponentPlan`.

    Each type's member table is entered on `tables`, the plan's, so a
    relation it makes is valid until the plan closes.
    """

    schema: RecordSchema
    con: DuckDBPyConnection
    #: Each field of the record's snapshot label -> PyPSA's index level it is, and its type.
    time: Mapping[str, tuple[str, DuckDBPyType]]
    #: The network's scenarios and their weights; `None` where it is deterministic.
    scenarios: Index | None
    tables: ExitStack

    @classmethod
    def of(
        cls,
        record: RecordLike,
        snapshots: Index,
        scenarios: Index | None,
        tables: ExitStack,
    ) -> _PlanForm:
        """The form of `record`'s network, whose snapshots and scenarios are given."""
        axis = unpacked(record.schema, SNAPSHOT, record.dimensions[SNAPSHOT])
        time = {
            field: (level, dtype)
            for field, level, dtype in zip(
                axis.columns, snapshots.levels, axis.types, strict=True
            )
        }
        return cls(record.schema, record.con, time, scenarios, tables)

    @property
    def keys(self) -> list[str]:
        """A member's key: PyPSA carries `scenario` as a level of a stochastic network."""
        return [ENTITY] if self.scenarios is None else [SCENARIO, ENTITY]

    def component(
        self,
        static: DuckDBPyRelation,
        attributes: Mapping[str, AttributePlan],
        exact: Container[str],
    ) -> tuple[ComponentPlan, Index]:
        """The plan of `static`'s members, in `_pos` order, and of the rows of `attributes` that name one of them, with its member table.

        The rows of a column in `exact` name a member each already and are
        kept unrestricted, since DuckDB estimates a restriction at a fifth of
        its rows. Where `static` holds its own `scenario`, a member is not at
        every scenario, and every column is restricted.

        Notes
        -----
        - [why DuckDB must be able to estimate each relation](https://energy-models.github.io/datarecord/about/storage/#why-duckdb-must-be-able-to-estimate-each-relation)
        """
        listed = self.tables.enter_context(
            Index.from_relation(
                _positioned(self._members(static), self.scenarios), self.keys, self.con
            )
        )
        whole = self.scenarios is None or SCENARIO not in static.columns
        attributes = {
            column: AttributePlan(
                self._rows(
                    held.rows, None if whole and column in exact else listed.rel
                ),
                held.flags,
            )
            for column, held in attributes.items()
        }
        return ComponentPlan(_listed(listed), MappingProxyType(attributes)), listed

    def _members(self, static: DuckDBPyRelation) -> DuckDBPyRelation:
        """`static` in `_pos` order without it, at each scenario in turn where stochastic, as PyPSA orders a static frame."""
        if self.scenarios is None or SCENARIO in static.columns:
            return static.order("_pos").project(star(exclude=["_pos"]))
        at = self.scenarios.rel.project(col(SCENARIO), col("_pos").alias("_spos"))
        crossed = static.set_alias("m").cross(at.set_alias("sc"))
        return crossed.order("_spos, _pos").project(
            col(SCENARIO), *(col(c) for c in static.columns if c != "_pos")
        )

    def _rows(
        self, long: DuckDBPyRelation, keyed: DuckDBPyRelation | None
    ) -> DuckDBPyRelation:
        """`long`'s rows of `keyed`'s members, every row where `keyed` is `None`, keyed as a member, the snapshot label as PyPSA's levels.

        A row over no `snapshot` is NULL in each level, and a row over no
        `scenario` of a stochastic network is at each scenario. A level is read
        off the label alone: an attribute may be over `period` itself.
        """
        rows = long
        if self.scenarios is not None and SCENARIO not in rows.columns:
            rows = _at_each_scenario(rows, self.scenarios.rel)
        multi = SNAPSHOT in self.schema.multi_dimensions
        time = (
            lit(None).cast(dtype).alias(level)
            if SNAPSHOT not in rows.columns
            else (col(SNAPSHOT)[field] if multi else col(SNAPSHOT)).alias(level)
            for field, (level, dtype) in self.time.items()
        )
        shaped = rows.project(*map(col, self.keys), *time, col("value"))
        return shaped if keyed is None else _of_members(shaped, keyed, self.keys)


def _snapshot_fields(schema: RecordSchema) -> list[str]:
    """The fields of the record's snapshot label: its multi-dimension's, else `snapshot` alone."""
    if SNAPSHOT in schema.multi_dimensions:
        return list(schema.over(SNAPSHOT))
    return [SNAPSHOT]


def _column_attribute(
    schema: RecordSchema, ctype: str, column: str
) -> tuple[str, int | None]:
    """The attribute and port `ctype`'s PyPSA `column` is read from, the port `None` where `schema` declares the attribute over no `connection`."""
    if ctype in _AXIS_TYPES:
        return column, None
    at = _at_port(ctype, column)
    if at is not None:
        spec = schema.attributes.get(at[0])
        if spec is not None and CONNECTION in spec.dims:
            return at
    return _INTERNAL_RESULTS.get(column, column), None


def _declared_value(
    schema: RecordSchema, ctype: str, column: str, registered: pd.Series | None
) -> DuckDBPyType | None:
    """The DuckDB type of `ctype`'s PyPSA `column`: its attribute's in `schema`, else its `registered` row's; `None` where neither declares it."""
    attribute, _ = _column_attribute(schema, ctype, column)
    if attribute in schema.attributes:
        return schema.duck_type(schema.attributes[attribute])
    if registered is not None:
        return DUCK_TYPES[_DTYPES.get(registered["typ"], "str")]
    return None


def _declared_default(schema: RecordSchema, ctype: str, attr: str) -> bool:
    """Whether `schema` declares a default of `attr` for `ctype`'s members."""
    return (
        attr in schema.attributes
        and schema.default_for(attr, **{CTYPE: ctype}) is not None
    )


def _quoted(names: Iterable[str]) -> str:
    """`names` as a list of quoted SQL identifiers."""
    return ", ".join(str(col(name)) for name in names)


def _duplicated(members: DuckDBPyRelation, keys: Sequence[str]) -> set[str]:
    """The names of `members` that more than one row holds at one key."""
    by = _quoted(keys)
    counted = members.aggregate(f"{by}, count(*) AS _rows", by)
    held = counted.filter(col("_rows") > lit(1)).project(col(ENTITY))
    return {name for (name,) in held.fetchall()}


def _repeated(rows: DuckDBPyRelation, keys: Sequence[str]) -> bool:
    """Whether two of `rows` share their `keys`, NULL matching NULL."""
    by = _quoted(keys)
    counted = rows.aggregate(f"{by}, count(*) AS _rows", by)
    return bool(counted.filter(col("_rows") > lit(1)).limit(1).fetchall())


def _of_members(
    rows: DuckDBPyRelation, members: DuckDBPyRelation, keys: Sequence[str]
) -> DuckDBPyRelation:
    """The `rows` naming a member of `members` by `keys`."""
    on = ex_all(col("r", k) == col("m", k) for k in keys)
    return rows.set_alias("r").join(members.set_alias("m"), on, how="semi")


def _unmatched(
    rows: DuckDBPyRelation, members: DuckDBPyRelation, keys: Sequence[str]
) -> bool:
    """Whether one of `rows` names no member of `members` by `keys`."""
    on = ex_all(col("r", k) == col("m", k) for k in keys)
    alone = rows.set_alias("r").join(members.set_alias("m"), on, how="anti")
    return bool(alone.limit(1).fetchall())


def _names_no_bus(
    members: DuckDBPyRelation, column: str, buses: DuckDBPyRelation | None
) -> bool:
    """Whether a member's `column` names a bus that is no member of `buses`, PyPSA's `""` naming none."""
    named = members.filter(col(column).isnotnull() & (col(column) != lit("")))
    if buses is None:
        return bool(named.limit(1).fetchall())
    known = buses.project(col(ENTITY)).set_alias("b")
    on = col("m", column) == col("b", ENTITY)
    alone = named.set_alias("m").join(known, on, how="anti")
    return bool(alone.limit(1).fetchall())


@dataclass(frozen=True, eq=False, repr=False)
class NetworkPlan:
    """A network as `PyPSATool.plan` plans it: small tables and DuckDB relations on `con`, built on demand.

    A plan is a scope. It holds a temporary table of each axis and of each
    type's members, which `close` drops, as leaving its `with` block does,
    and a relation it returns is valid until then. Without `with`, the tables
    stay until `close` or until the connection closes. `replace` returns a
    variant, and `network` builds what a plan holds.

    Notes
    -----
    - [planning a build](https://energy-models.github.io/datarecord/reference/tools/#planning-a-build)
    - [transforming a plan](https://energy-models.github.io/datarecord/reference/tools/#transforming-a-plan)
    """

    _snapshots: Index
    _periods: Index | None
    _scenarios: Index | None
    _meta: Mapping[str, Any]
    _shapes: pd.DataFrame | None
    _components: Mapping[str, ComponentPlan]
    #: Each type's member table, its rows in `c.static` order.
    _listed: Mapping[str, Index]
    #: The record planned from, kept for its relations' lifetime and read for its schema.
    _record: RecordLike
    #: The tables of the plan and of every variant made from it, which `close` drops.
    _tables: ExitStack
    #: The types `replace` changed, whose rows may name a member or a snapshot outside the plan.
    _changed: frozenset[str]
    #: Whether every row of an unchanged type is at one of `snapshots` (`_bounded`).
    _spanned: bool

    @property
    def con(self) -> DuckDBPyConnection:
        """The record's connection, which every relation of the plan is on."""
        return self._record.con

    @property
    def snapshots(self) -> pd.DataFrame:
        """PyPSA's snapshot weightings, indexed by the network's snapshots.

        The index's level names, `snapshot`, or `period` and `timestep`, are
        the snapshot columns of every attribute's rows.
        """
        return self._snapshots.frame

    @property
    def periods(self) -> pd.DataFrame | None:
        """PyPSA's investment period weightings, indexed by `period`; `None` where the network is single-period."""
        return None if self._periods is None else self._periods.frame

    @property
    def scenarios(self) -> pd.Series | None:
        """Each scenario's weight, indexed by `scenario`; `None` where the network is deterministic."""
        return None if self._scenarios is None else self._scenarios.frame["weight"]

    @property
    def meta(self) -> Mapping[str, Any]:
        """The network's `attributes`, its `meta` and its `crs`."""
        return self._meta

    @property
    def shapes(self) -> pd.DataFrame | None:
        """The network's shapes, indexed by name, with `component`, `idx`, `type` and `geometry` as WKT; `None` where it has none."""
        return self._shapes

    @property
    def components(self) -> Mapping[str, ComponentPlan]:
        """Each type with members, in the order `network` adds them.

        The types the record holds as dimensions of their own, Bus first, then
        the entity types; `replace` adds a new type last.
        """
        return self._components

    def __enter__(self) -> NetworkPlan:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        """Drop the tables of the plan and of every variant `replace` made from it, or from its root.

        A relation of any of them fails once they are dropped. A second
        `close` does nothing.

        Notes
        -----
        - [planning a build](https://energy-models.github.io/datarecord/reference/tools/#planning-a-build)
        """
        self._tables.close()

    def scratch(self, rel: DuckDBPyRelation) -> DuckDBPyRelation:
        """`rel`, a relation on `con`, copied into a temporary table on the plan's tables and read as one.

        `close` drops the table with the plan's own, so the relation returned
        is valid until the plan, or the plan it was made from, closes.

        Notes
        -----
        - [transforming a plan](https://energy-models.github.io/datarecord/reference/tools/#transforming-a-plan)
        """
        return self._tables.enter_context(scratch_table(self.con, rel))

    def replace(self, *, trim: bool = True, **changes: Any) -> NetworkPlan:
        """A variant of the plan with `changes`, on the plan's tables, valid until the plan closes.

        The variant puts what changed in tables of its own and reads the
        plan's for the rest. It copies each relation of `members` into a
        table, so a caller may drop what it reads once `replace` returns, and
        reads the rows of `attributes` when it reads them.

        Parameters
        ----------
        trim
            With `members`, also keep each narrowed type's attribute rows and
            declared holders of its kept members alone. Without it, the caller
            vouches that they name only those, and `add_series` refuses a
            declared holder that is not.

        Other Parameters
        ----------------
        snapshots : pandas.DataFrame
            PyPSA's snapshot weightings, indexed by the snapshots, the levels
            named as those of `snapshots`.
        periods : pandas.DataFrame or None
            PyPSA's investment period weightings, indexed by `period`.
        scenarios : pandas.Series or None
            Each scenario's weight, indexed by `scenario`. A change rebuilds
            every type's member table in the new scenario order.
        meta : Mapping
            The network's `attributes`, `meta` and `crs`.
        shapes : pandas.DataFrame or None
            The shapes, as `shapes` holds them.
        components : Mapping of str to ComponentPlan or None
            The types that change, each to its new `ComponentPlan`, or to
            `None` where the variant holds no member of it. The types left out
            keep the plan's.
        attributes : Mapping of str to Mapping
            The types whose attributes change, each to a mapping of PyPSA's
            column to its `AttributePlan`, or to `None` to remove the
            column. The columns left out keep the plan's, and the type keeps
            its member table.
        members : Mapping of str to DuckDBPyRelation
            The types to narrow, each to a relation naming in `entity` the
            members it keeps, which stay in the plan's order. `replace` reads
            the relation only before it returns, and copies the kept members
            into a table. `attributes` of the type apply first.

        Raises
        ------
        TypeError
            If a keyword is none of the above.
        KeyError
            If `attributes` or `members` names a type the plan holds no member
            of, or `components` removes one. If `attributes` removes a column
            its type does not have, or `members` names a member its type does
            not hold.
        ValueError
            If `snapshots` is indexed by other levels than the plan's,
            `components` and `attributes` or `members` both name a type,
            `members` keeps no member of a type, or `trim=False` comes without
            `members`.

        Notes
        -----
        - [transforming a plan](https://energy-models.github.io/datarecord/reference/tools/#transforming-a-plan)
        """
        if unknown := sorted(changes.keys() - _REPLACEABLE):
            msg = f"`replace` takes no {unknown}; change one of {sorted(_REPLACEABLE)}"
            raise TypeError(msg)
        tables, con = self._tables, self.con
        snapshots = self._snapshots
        if "snapshots" in changes:
            frame = changes["snapshots"]
            if list(frame.index.names) != self._levels:
                msg = (
                    f"`replace(snapshots=...)` takes a frame indexed by "
                    f"{list(frame.index.names)}, where the rows' snapshot columns "
                    f"are {self._levels}; name its index's levels so"
                )
                raise ValueError(msg)
            snapshots = tables.enter_context(Index.from_pandas(frame, con))
        periods = self._periods
        if "periods" in changes:
            frame = changes["periods"]
            periods = (
                None
                if frame is None
                else tables.enter_context(Index.from_pandas(frame, con))
            )
        scenarios = self._scenarios
        retabled: Mapping[str, ComponentPlan | None] = changes.get("components", {})
        patched: Mapping[str, Mapping[str, AttributePlan | None]] = changes.get(
            "attributes", {}
        )
        if unheld := sorted(patched.keys() - self._components.keys()):
            msg = (
                f"`replace(attributes=...)` names {unheld}, which the plan holds no "
                f"member of; add a type with `components`"
            )
            raise KeyError(msg)
        if both := sorted(patched.keys() & retabled.keys()):
            msg = (
                f"`replace` names {both} in both `components` and `attributes`; "
                f"give the type's attributes in its `ComponentPlan`"
            )
            raise ValueError(msg)
        narrowed: Mapping[str, DuckDBPyRelation] = changes.get("members", {})
        self._refuse_narrowing(narrowed, retabled, trim)
        gone = sorted(
            ctype
            for ctype, planned in retabled.items()
            if planned is None and ctype not in self._components
        )
        if gone:
            msg = (
                f"`replace(components=...)` removes {gone}, which the plan holds "
                f"no member of; remove only a type the plan holds"
            )
            raise KeyError(msg)
        absent = sorted(
            (ctype, column)
            for ctype, columns in patched.items()
            for column, held in columns.items()
            if held is None and column not in self._components[ctype].attributes
        )
        if absent:
            msg = (
                f"`replace(attributes=...)` removes {absent}, columns their types "
                f"do not have; remove only a column the type has"
            )
            raise KeyError(msg)
        if "scenarios" in changes:
            weights = changes["scenarios"]
            scenarios = (
                None
                if weights is None
                else tables.enter_context(
                    Index.from_pandas(
                        weights.rename("weight").rename_axis(SCENARIO).to_frame(), con
                    )
                )
            )
            retabled = {**self._components, **retabled}
        keys = [ENTITY] if scenarios is None else [SCENARIO, ENTITY]
        components = dict(self._components)
        listed = dict(self._listed)
        for ctype, planned in retabled.items():
            if planned is None:
                del components[ctype], listed[ctype]
                continue
            members = _positioned(planned.members, scenarios)
            listed[ctype] = tables.enter_context(
                Index.from_relation(members, keys, con)
            )
            components[ctype] = ComponentPlan(
                _listed(listed[ctype]), planned.attributes
            )
        for ctype, columns in patched.items():
            planned = components[ctype]
            merged = {**planned.attributes, **columns}
            attributes = {c: held for c, held in merged.items() if held is not None}
            components[ctype] = ComponentPlan(
                planned.members, MappingProxyType(attributes)
            )
        for ctype, given in narrowed.items():
            narrow = Index.from_relation(_kept(listed[ctype], given), keys, con)
            kept = listed[ctype] = tables.enter_context(narrow)
            of_kept = components[ctype].attributes
            if trim:
                of_kept = MappingProxyType(
                    {c: _trimmed(held, kept, keys) for c, held in of_kept.items()}
                )
            components[ctype] = ComponentPlan(_listed(kept), of_kept)
        return NetworkPlan(
            snapshots,
            periods,
            scenarios,
            changes.get("meta", self._meta),
            changes.get("shapes", self._shapes),
            components,
            listed,
            self._record,
            tables,
            self._changed.union(retabled, patched, narrowed),
            self._spanned and "snapshots" not in changes,
        )

    def _refuse_narrowing(
        self,
        narrowed: Mapping[str, DuckDBPyRelation],
        retabled: Mapping[str, ComponentPlan | None],
        trim: bool,
    ) -> None:
        """Raise where `replace(members=...)` narrows what the plan cannot, or `trim` comes without it.

        Checks the types before it queries, and each relation before
        `replace` makes a table of it.
        """
        if not trim and not narrowed:
            msg = "`replace(trim=False)` narrows nothing; pass it with `members`"
            raise ValueError(msg)
        if unheld := sorted(narrowed.keys() - self._components.keys()):
            msg = (
                f"`replace(members=...)` names {unheld}, which the plan holds no "
                f"member of; add a type with `components`"
            )
            raise KeyError(msg)
        if both := sorted(narrowed.keys() & retabled.keys()):
            msg = (
                f"`replace` names {both} in both `components` and `members`; "
                f"give the type's members in its `ComponentPlan`"
            )
            raise ValueError(msg)
        strays = sorted(
            (ctype, name)
            for ctype, given in narrowed.items()
            for (name,) in _strays(given, self._listed[ctype].rel).fetchall()
        )
        if strays:
            msg = (
                f"`replace(members=...)` names {strays}, which their types do not "
                f"hold; keep only members the type holds"
            )
            raise KeyError(msg)
        empty = sorted(
            ctype for ctype, given in narrowed.items() if not given.limit(1).fetchall()
        )
        if empty:
            msg = (
                f"`replace(members=...)` keeps no member of {empty}; remove a type "
                f"with `components={{ctype: None}}`"
            )
            raise ValueError(msg)

    @property
    def _keys(self) -> list[str]:
        """A member's key: PyPSA carries `scenario` as a level of a stochastic network."""
        return [ENTITY] if self._scenarios is None else [SCENARIO, ENTITY]

    @property
    def _levels(self) -> list[str]:
        """The snapshot levels, the snapshot columns of an attribute's rows."""
        return list(self._snapshots.levels)

    @property
    def series_columns(self) -> dict[str, tuple[str, ...]]:
        """Each type's PyPSA columns whose rows vary over `snapshot`, outputs among them.

        A selection overstates what varies, so a column may have no holders.
        """
        return {
            ctype: tuple(
                column
                for column, held in planned.attributes.items()
                if SNAPSHOT in held.flags.varies
            )
            for ctype, planned in self._components.items()
        }

    @property
    def snapshot_keys(self) -> DuckDBPyRelation:
        """The plan's snapshots, a row each: `label`, PyPSA's index levels, and `position`, from 0 in `n.snapshots`.

        `label` is the record's label of the snapshot at those levels, so a
        snapshot the record lacks has one that no label of the record matches.
        """
        schema = self._record.schema
        fields = _snapshot_fields(schema)
        levels = self._levels
        rel = self._snapshots.rel.project(
            *(col(level).alias(f) for f, level in zip(fields, levels, strict=True)),
            (col("_pos") - lit(1)).alias("position"),
        )
        label = (
            packed(schema, SNAPSHOT, fields, {})
            if SNAPSHOT in schema.multi_dimensions
            else col(SNAPSHOT)
        )
        return cast_declared(schema, rel).project(
            label.alias("label"),
            *(col(f).alias(level) for f, level in zip(fields, levels, strict=True)),
            col("position"),
        )

    def columns(self, ctype: str) -> Mapping[str, tuple[str, int | None]]:
        """`ctype`'s PyPSA columns read from attributes, each with its attribute and port, `None` where the record holds it over no `connection`.

        A one-port type's column is at port `0` only where the record holds its
        attribute per connection: `PyPSATool.attribute_of` reads PyPSA's
        registry alone.

        Raises
        ------
        KeyError
            If the plan holds no member of `ctype`.
        """
        schema = self._record.schema
        return {
            column: _column_attribute(schema, ctype, column)
            for column in self._components[ctype].attributes
        }

    def series(self, ctype: str, column: str) -> DuckDBPyRelation:
        """The rows of `ctype`'s PyPSA `column` that `network` places in `c.dynamic[column]`.

        Columns `entity`, `scenario` where the network is stochastic, PyPSA's
        index levels, and `value`. Only rows of the type's members at the
        plan's snapshots with a value: a member without one takes its static
        value, and `network` leaves NaN at a snapshot a member holding others
        lacks.

        Raises
        ------
        KeyError
            If the plan holds no member of `ctype`, or `ctype` no `column`.

        Notes
        -----
        - [planning a build](https://energy-models.github.io/datarecord/reference/tools/#planning-a-build)
        """
        keys, levels = self._keys, self._levels
        held = self._timed(ctype, column)
        changed = ctype in self._changed
        if changed:
            held = _of_members(held, self._listed[ctype].rel, keys)
        if changed or not self._spanned:
            at = ex_all(col("r", level) == col("s", level) for level in levels)
            held = held.set_alias("r").join(
                self._snapshots.rel.set_alias("s"), at, how="semi"
            )
        return held.project(*map(col, keys), *map(col, levels), col("value"))

    def statics(self, ctype: str, column: str) -> DuckDBPyRelation:
        """The values of `ctype`'s PyPSA `column` that `network` places in `c.static[column]`, a row per member.

        Columns `entity`, `scenario` where the network is stochastic, and
        `value`: a member's static row of `column`, else its `members` column
        of the name, else PyPSA's default. A column with a series holds its
        static value here. Of LineType and TransformerType, a member named as
        one of PyPSA's standard types holds the plan's value, where `network`
        keeps the library's.

        Raises
        ------
        KeyError
            If the plan holds no member of `ctype`, or `network` gives
            `ctype` no static `column`: one PyPSA keeps only as a series, or
            one neither PyPSA nor the plan holds.

        Notes
        -----
        - [planning a build](https://energy-models.github.io/datarecord/reference/tools/#planning-a-build)
        """
        planned = self._components[ctype]
        keys = self._keys
        registered = _registered(ctype, column)
        held = planned.attributes.get(column)
        rows = held.rows if held is not None and _static_held(held.flags) else None
        own = [column] if column in planned.members.columns else []
        if (registered is None and rows is None and not own) or (
            registered is not None and not registered["static"]
        ):
            msg = (
                f"`statics({ctype!r}, {column!r})` names no column of the static "
                f"frame `network` builds; read a column PyPSA keeps only as a "
                f"series with `series`"
            )
            raise KeyError(msg)
        joined = self._listed[ctype].rel.set_alias("m")
        values = [col("m", c) for c in own]
        if rows is not None:
            static = rows.filter(_untimed_rows(self._levels))
            static = static.project(*map(col, keys), col("value")).set_alias("a")
            on = ex_all(col("m", k) == col("a", k) for k in keys)
            joined = joined.join(static, on, how="left")
            values.insert(0, col("a", "value"))
        schema = self._record.schema
        dtype = _declared_value(schema, ctype, column, registered)
        if dtype is None:
            dtype = joined.project(values[0]).types[0]
        default = None if registered is None else _default(registered["default"])
        value = coalesce(*values, lit(default)).cast(dtype).alias("value")
        return joined.project(*(col("m", k) for k in keys), value)

    def holders(self, ctype: str, column: str) -> pd.Index:
        """The members `series` holds rows of, in `c.static` order, by `(scenario, name)` where the network is stochastic.

        `c.dynamic[column].columns`, unless PyPSA keeps no static `column`, as
        of an output: `network` then gives every member a column, at the
        default where it holds no row.

        Where the column's `AttributePlan` declares `holders`, the members
        among them, read without a query.

        Raises
        ------
        KeyError
            If the plan holds no member of `ctype`, or `ctype` no `column`.
        """
        declared = _called(self._components[ctype].attributes[column].holders)
        listed = self._listed[ctype]
        if declared is not None:
            return listed.index[listed.index.isin(declared)]
        rows = self.series(ctype, column)
        return listed.index[_present(rows, listed.rel, self._keys) - 1]

    def verify(self, *, scan_series: bool = False) -> Requirements:
        """What `network` needs of the plan and the plan lacks; falsy if it holds it.

        Reports in `categories` a type PyPSA does not know, in `attributes` a
        required PyPSA column of a type that neither `members` nor
        `attributes` holds and the record declares no default of, in
        `names` a member name two rows of `members` hold, and in `dangling`
        a `bus*` column of `members` naming a bus that no member of `Bus` is.
        With `scan_series`, which reads every row of every attribute, also
        a column in `dangling` where a row names no member, and in
        `unsupported_values` where two rows hold one coordinate.

        Notes
        -----
        - [checking a plan](https://energy-models.github.io/datarecord/reference/tools/#checking-a-plan)
        """
        reports = (
            self._verify_type(ctype, planned, scan_series)
            for ctype, planned in self._components.items()
        )
        return reduce(operator.or_, reports, Requirements())

    def _verify_type(
        self, ctype: str, planned: ComponentPlan, scan_series: bool
    ) -> Requirements:
        """`verify` of one type, which reads its member tables rather than `members`."""
        if ctype not in _known_types():
            return Requirements(categories=frozenset({ctype}))
        schema = self._record.schema
        keys = self._keys
        listed = self._listed[ctype].rel
        held = {*planned.members.columns, *planned.attributes}
        missing = {
            (ctype, attr)
            for attr in _required_attributes(ctype)
            if attr not in held and not _declared_default(schema, ctype, attr)
        }
        buses = self._listed.get("Bus")
        known = None if buses is None else buses.rel
        dangling = {
            (ctype, column)
            for column in planned.members.columns
            if _BUS_COLUMN.fullmatch(column) and _names_no_bus(listed, column, known)
        }
        repeated: set[tuple[str, str]] = set()
        if scan_series:
            for column, attribute in planned.attributes.items():
                if _unmatched(attribute.rows, listed, keys):
                    dangling.add((ctype, column))
                if _repeated(attribute.rows, [*keys, *self._levels]):
                    repeated.add((ctype, column))
        return Requirements(
            attributes=frozenset(missing),
            names=frozenset(_duplicated(listed, keys)),
            dangling=frozenset(dangling),
            unsupported_values=frozenset(repeated),
        )

    def network(self, *, series: bool = True) -> pypsa.Network:
        """The network the plan holds, or without `series` the same with no series value: `dynamic` as PyPSA leaves it.

        `skeleton`, then `add_static` of each type of `components` and of the
        shapes, then `add_series` of each of `series_columns`.

        Raises
        ------
        ValueError
            As `add_static` raises.

        Notes
        -----
        - [building a plan step by step](https://energy-models.github.io/datarecord/reference/tools/#building-a-plan-step-by-step)
        """
        n = self.skeleton()
        for ctype in (*self._components, _SHAPE):
            self.add_static(n, ctype)
        if series:
            for ctype, columns in self.series_columns.items():
                for column in columns:
                    self.add_series(n, ctype, column)
        return n

    def skeleton(self) -> pypsa.Network:
        """A network with the plan's `meta`, snapshots, periods and scenarios, and no component but PyPSA's standard types: the first step of `network`."""
        import pypsa

        n = pypsa.Network()
        _apply_network_attributes(n, dict(self._meta["attributes"]))
        n.meta = dict(self._meta["meta"])
        if self._meta["crs"] is not None:
            n.to_crs(self._meta["crs"])
        n.set_snapshots(self.snapshots.index)
        if self.periods is not None:
            n.periods = self.periods.index
            n.investment_period_weightings = self.periods
        n.snapshot_weightings = self.snapshots
        if self.scenarios is not None:
            # Not `_scenarios_data`: `set_scenarios` gives the empty frames their `scenario` level.
            n.set_scenarios(self.scenarios)
        _broadcast_standard_types(n)
        return n

    def add_static(self, n: pypsa.Network, ctype: str) -> None:
        """Add `ctype`'s static frame to `n`, a network `skeleton` made: a SubNetwork with its `obj`, and with `ctype` `"Shape"` the shapes.

        Raises
        ------
        KeyError
            If the plan holds no member of `ctype`, or a member at a scenario
            the plan does not hold.
        ValueError
            If `ctype` is not Bus and `n` holds no bus where the plan has
            some, if `n` holds one of `ctype`'s members already, or if two
            rows of `members`, or two static rows of an attribute, share a
            key.

        Notes
        -----
        - [building a plan step by step](https://energy-models.github.io/datarecord/reference/tools/#building-a-plan-step-by-step)
        """
        if ctype != "Bus" and "Bus" in self._components and n.c.Bus.static.empty:
            msg = (
                f"`add_static(n, {ctype!r})` follows Bus's step and `n` holds no "
                f"bus; run `add_static(n, 'Bus')` first ({_STEPS})"
            )
            raise ValueError(msg)
        if ctype == _SHAPE:
            if self._shapes is not None:
                _add_shapes(n, self._shapes)
            return
        planned = self._components[ctype]
        scenarios = None if self._scenarios is None else self._scenarios.index
        frame = _assign_static(
            self._listed[ctype],
            planned.attributes,
            self._keys,
            self._levels,
            scenarios,
            self.con,
        )
        if frame.index.has_duplicates:
            self._refuse_repeated_statics(ctype)
        _imported(n, frame, ctype)
        if ctype == "SubNetwork":
            _attach_sub_networks(n)

    def add_series(self, n: pypsa.Network, ctype: str, column: str) -> None:
        """Add `ctype`'s series of `column` to `n`, which holds `ctype`'s static frame: the rows of `series`, placed.

        Where the column's `AttributePlan` declares `holders`, `add_series`
        reads the rows once and the frame's columns are the holders. Without
        them, it reads the rows twice.

        Raises
        ------
        KeyError
            If the plan holds no member of `ctype`, or `ctype` no `column`.
        ValueError
            If `n` holds no member of `ctype`, or a series of `column`
            already. With `holders`, also if a holder is no member of `ctype`
            in `n`, a row is at a member outside `holders`, or a holder has no
            row.

        Notes
        -----
        - [building a plan step by step](https://energy-models.github.io/datarecord/reference/tools/#building-a-plan-step-by-step)
        """
        c = n.c[ctype]
        if c.static.empty:
            msg = (
                f"`add_series(n, {ctype!r}, {column!r})` places values by the "
                f"members of {ctype} in `n`, which holds none; run "
                f"`add_static(n, {ctype!r})` first ({_STEPS})"
            )
            raise ValueError(msg)
        if column in c.dynamic and not c.dynamic[column].columns.empty:
            msg = (
                f"`add_series(n, {ctype!r}, {column!r})` adds a series `n` holds "
                f"already; add each column's series to a network once ({_STEPS})"
            )
            raise ValueError(msg)
        rows = self.series(ctype, column)
        keys = self._keys
        with ExitStack() as scratch:
            snapshots = _held_as(n.snapshots, self._snapshots, scratch, self.con)
            entries = c.static.index.set_names(keys)
            members = _held_as(entries, self._listed[ctype], scratch, self.con)
            wide = _series_frame(
                rows,
                keys,
                snapshots,
                members,
                c.static.index,
                _called(self._components[ctype].attributes[column].holders),
                f"`add_series(n, {ctype!r}, {column!r})`",
            )
        if wide.columns.empty:
            n._import_series_from_df(wide, ctype, column)
        else:
            c.dynamic[column] = _as_series(c, column, wide)

    def _refuse_repeated_statics(self, ctype: str) -> None:
        """Raise where two static rows of one of `ctype`'s attributes hold one member, as the static frame's left join repeats that member."""
        untimed = _untimed_rows(self._levels)
        repeated = sorted(
            column
            for column, held in self._components[ctype].attributes.items()
            if _repeated(held.rows.filter(untimed), self._keys)
        )
        if repeated:
            msg = (
                f"`add_static(n, {ctype!r})` finds two static rows of {repeated} "
                f"at one member; give each member one static row ({_STEPS})"
            )
            raise ValueError(msg)

    def _timed(self, ctype: str, column: str) -> DuckDBPyRelation:
        """The rows of `ctype`'s `column` at a snapshot and with a value.

        `IS NOT NULL` on each level, not a negated `_untimed_rows`, which DuckDB
        estimates at a fifth of the rows rather than by the column's NULLs.
        """
        long = self._components[ctype].attributes[column].rows
        timed = ex_all(col(level).isnotnull() for level in self._levels)
        return long.filter(timed & col("value").isnotnull())


#: The keywords `NetworkPlan.replace` takes.
_REPLACEABLE = frozenset(
    {
        "snapshots",
        "periods",
        "scenarios",
        "meta",
        "shapes",
        "components",
        "attributes",
        "members",
    }
)


def _held_as(
    entries: pd.Index, planned: Index, scratch: ExitStack, con: DuckDBPyConnection
) -> Index:
    """`planned` where its entries are `entries`, else `entries` in a table of their own on `scratch`.

    `add_series` takes any network, and `add_static` leaves out a member named
    as one of PyPSA's standard types, so `n`'s index may differ from the plan's.
    """
    if entries.equals(planned.index):
        return planned
    return scratch.enter_context(Index.from_pandas(entries, con))


# -- the tool ---------------------------------------------------------------


class PyPSATool(Tool):
    """Build a `pypsa.Network` from a record and read its results back."""

    name = "pypsa"
    schema = Schema()

    def component_types(self) -> frozenset[str]:
        """The component types PyPSA's type registry knows."""
        return _known_types()

    def requires(self, record: RecordLike) -> Requirements:
        """PyPSA's axes, the record's component types PyPSA knows, and their required attributes by source."""
        known = self.component_types()
        ctypes = {ct for ct in _components(record) if ct in known}
        return Requirements(
            dimensions=REQUIRED_DIMS,
            categories=frozenset(ctypes),
            attributes=frozenset(
                (ct, src)
                for ct in ctypes
                for attr in _required_attributes(ct)
                for src in self.schema.sources(ct, attr)
            ),
        )

    def verify(self, record: RecordLike) -> Requirements:
        """What this record, a selection narrowed as `build` narrows it, fails to supply for a PyPSA build; falsy if it is usable.

        Reports PyPSA's axes the schema lacks, `partial` dimensions and dimensions of its own this
        tool cannot honour (and nothing else where it finds any), component
        types PyPSA does not know, required attributes (by source) with no
        row, property or declared default, a port's bus where a member has no
        connection there, curves and values a network would hold one of
        (`_unheld`), a one-port type's `bus` at a port but `0`, and in
        `ignored` stored attributes a type does not take,
        which `build` leaves out.

        Raises
        ------
        ValueError
            If `record` is a selection `build` refuses (`_narrowed`).

        Notes
        -----
        - [AttributeSpec](https://energy-models.github.io/datarecord/reference/schema/#attributes)
        - [consuming a record](https://energy-models.github.io/datarecord/reference/tools/)
        - [selecting before a build](https://energy-models.github.io/datarecord/reference/tools/#selecting-before-a-build)
        """
        return self._verify(_narrowed(record))[0]

    def _verify(
        self, record: RecordLike
    ) -> tuple[Requirements, dict[str, _TypeMembers]]:
        """`verify`, with the members it read for each known type, for `build` to reuse; empty where a `partial` or dimension check failed."""
        dims = REQUIRED_DIMS - set(record.schema.dimensions) - _squeezed(record)
        unsupported_partial = self._unsupported_partial(record)
        unsupported_dims = self._unsupported_dims(record)
        if unsupported_partial or unsupported_dims:
            return Requirements(
                dimensions=frozenset(dims),
                unsupported_partial=frozenset(unsupported_partial),
                unsupported_dimensions=frozenset(unsupported_dims),
            ), {}

        categories: set[str] = set()
        attributes: set[tuple[str, str]] = set()
        unsupported_values: set[tuple[str, str]] = set()
        ignored: set[tuple[str, str]] = set()

        known = self.component_types()
        declared = record.schema
        unheld = _unheld(record, record.flags())
        unsupported_values |= {
            (_TYPE_OF[dim], attr)
            for attr in unheld
            for dim in declared.attributes[attr].dims & set(_TYPE_OF)
        }
        read: dict[str, _TypeMembers] = {}
        ctypes = _components(record)
        connection_frame = _record_connections(record) if known & set(ctypes) else None
        for ctype in ctypes:
            if ctype not in known:
                categories.add(ctype)
                continue
            resolved = record.flags(**{CTYPE: ctype})
            taken = _taken(declared, ctype, resolved)
            ignored |= {(ctype, attr) for attr in resolved if attr not in taken}
            unsupported_values |= {
                (ctype, attr)
                for attr in taken
                if resolved[attr].breakpoints
                or resolved[attr].varies.intersection(unheld.get(attr, ()))
            }
            read[ctype] = _TypeMembers.of(record, ctype, connection_frame, resolved)
            connections = read[ctype].connections
            if (
                connections is not None
                and not connections[PORT].map(_port_table(ctype).takes).all()
            ):
                unsupported_values.add((ctype, BUS))
            static_cols = read[ctype].columns
            from_connections = read[ctype].port_attributes(ctype)
            for attr in _required_attributes(ctype):
                for src in self.schema.sources(ctype, attr):
                    if src in resolved or src in static_cols or src in from_connections:
                        continue
                    if (
                        src in declared.attributes
                        and declared.default_for(src, **{CTYPE: ctype}) is not None
                    ):
                        continue
                    attributes.add((ctype, src))
        return Requirements(
            dimensions=frozenset(dims),
            categories=frozenset(categories),
            attributes=frozenset(attributes),
            unsupported_values=frozenset(unsupported_values),
            ignored=frozenset(ignored),
        ), read

    def _unsupported_partial(self, record: RecordLike) -> set[str]:
        """The `partial` dimensions this tool cannot honour: `snapshot`.

        A component's whole series must come from one layer for PyPSA's static/series split.

        Notes
        -----
        - [partial](https://energy-models.github.io/datarecord/reference/layers/#partial)
        """
        defs = record.schema
        return {SNAPSHOT} if SNAPSHOT in defs.partial_dimensions else set()

    def _unsupported_dims(self, record: RecordLike) -> set[str]:
        """The record's dimensions of its own (`_own_dims`): one network has none, a collection (`PyPSACollection`) is over one.

        Notes
        -----
        - [a collection](https://energy-models.github.io/datarecord/reference/tools/#a-collection)
        """
        return set(_own_dims(record.schema))

    def build(self, record: RecordLike) -> pypsa.Network:
        """The resolved network: `plan(record).network()`, the plan closed after.

        Raises
        ------
        ValueError
            As `plan` and `NetworkPlan.network` raise.
        UnsupportedRecordError
            As `plan` raises.

        Notes
        -----
        - [consuming a record](https://energy-models.github.io/datarecord/reference/tools/)
        """
        with self.plan(record) as plan:
            return plan.network()

    def plan(self, record: RecordLike) -> NetworkPlan:
        """The resolved network, planned as relations on `record.con` and not yet built.

        A selection (`Record.select`) plans the network of its labels,
        selected once more as PyPSA holds it (`_narrowed`): a squeezed
        `period` is a single-period network without `investment_period`, a
        squeezed `scenario` a deterministic one, and kept scenarios' weights
        are renormalised. A record with a dimension of its own is refused, as
        `PyPSACollection` plans it, and a selection at one label of that dimension
        plans the member there.

        Raises
        ------
        ValueError
            If `record` is a selection squeezing a dimension but `period`,
            `scenario` or a dimension of its own, or holding no snapshot, or
            keeping scenarios weighing nothing in all, or if an attribute's
            rows name several labels of a dimension PyPSA holds it without
            (`_unheld`).
        UnsupportedRecordError
            If `verify` reports anything missing, a dimension of the record's own included.

        Notes
        -----
        - [consuming a record](https://energy-models.github.io/datarecord/reference/tools/)
        - [the broadcast rule](https://energy-models.github.io/datarecord/reference/data-model/#the-broadcast-rule)
        - [selecting before a build](https://energy-models.github.io/datarecord/reference/tools/#selecting-before-a-build)
        - [planning a build](https://energy-models.github.io/datarecord/reference/tools/#planning-a-build)
        """
        record = _narrowed(record)
        flagged = record.flags()
        if unheld := _unheld(record, flagged):
            over = ", ".join(f"`{attr}` over {dims}" for attr, dims in unheld.items())
            msg = (
                f"A network holds one value of {over}, where the record holds "
                "several labels its rows name: select one label as a list of "
                "one, or build a network per `period` with `PyPSACollection`"
            )
            raise ValueError(msg)
        missing, read = self._verify(record)
        if missing:
            raise UnsupportedRecordError(self.name, missing)

        shape = NetworkShape(record.schema, record.dimensions)
        axes = _new_network(record, shape)
        con = record.con
        with ExitStack() as tables:
            snapshots = tables.enter_context(
                Index.from_pandas(axes.snapshot_weightings, con)
            )
            periods = (
                tables.enter_context(
                    Index.from_pandas(axes.investment_period_weightings, con)
                )
                if shape.multiperiod
                else None
            )
            scenarios = (
                tables.enter_context(
                    Index.from_pandas(axes.scenario_weightings[["weight"]], con)
                )
                if shape.stochastic
                else None
            )
            form = _PlanForm.of(record, snapshots, scenarios, tables)
            settled = _one_labelled(record)
            if shape.stochastic:
                settled[SCENARIO] = record.dimensions[SCENARIO]
            bounded = _bounded(record)
            planned = {
                ctype: self._plan_labels(record, ctype, flagged, settled, form, bounded)
                for ctype in _AXIS_TYPES
            }
            alone = _alone(record, read) if bounded else {}
            for ctype, members in read.items():
                planned[ctype] = self._plan_members(
                    record,
                    ctype,
                    members,
                    flagged,
                    settled,
                    form,
                    alone.get(ctype, frozenset()),
                )
            held = {c: p for c, p in planned.items() if p is not None}
            meta = record.schema.meta
            return NetworkPlan(
                snapshots,
                periods,
                scenarios,
                {
                    "attributes": meta.get("attributes") or {},
                    "meta": meta.get("meta") or {},
                    "crs": meta.get("crs"),
                },
                _shape_frame(record),
                {c: component for c, (component, _) in held.items()},
                {c: listed for c, (_, listed) in held.items()},
                record,
                tables.pop_all(),
                frozenset(),
                bounded,
            )

    def _plan_labels(
        self,
        record: RecordLike,
        ctype: str,
        flagged: dict[str, Flags],
        settled: Mapping[str, DuckDBPyRelation],
        form: _PlanForm,
        bounded: bool,
    ) -> tuple[ComponentPlan, Index] | None:
        """An `_AXIS_TYPES` type's plan and member table: its dimension's labels with their properties, defaults applied, and the attributes over it, settled over its labels and `settled`; `None` where it has no label.

        Where `bounded` (`_bounded`), a row of an attribute read as stored
        names a label, so its rows are left unrestricted.
        """
        dim = _AXIS_TYPES[ctype]
        frame = record.properties.get(dim)
        if frame is None or not frame.limit(1).fetchall():
            return None
        schema = record.schema
        outlines = _shape_properties(schema, dim)
        names = [name for name in schema.properties[dim] if name not in outlines]
        labels = with_defaults(schema, dim, frame, names, record.con)
        static = _keyed_as_entity(_empty_for_none(labels), dim).project(star(), _POS)
        over = {**settled, dim: labels}
        attributes = {
            attr: AttributePlan(
                _keyed_as_entity(
                    self.schema.resolve(
                        record, ctype, attr, over, flagged, filter=False
                    ),
                    dim,
                ),
                flagged[attr],
            )
            for attr, spec in schema.attributes.items()
            if attr in flagged and dim in spec.dims
        }
        exact = [
            attr
            for attr in attributes
            if bounded and self.schema.attr(ctype, attr).compute is None
        ]
        return form.component(static, attributes, exact)

    def _plan_members(
        self,
        record: RecordLike,
        ctype: str,
        read: _TypeMembers,
        flagged: dict[str, Flags],
        settled: Mapping[str, DuckDBPyRelation],
        form: _PlanForm,
        alone: frozenset[str],
    ) -> tuple[ComponentPlan, Index] | None:
        """An entity type's plan and member table: its members with the buses and per-port columns of their connections, and the attributes it takes, settled over them and `settled`; `None` where the record has no `ctype` property.

        The rows of an attribute read as stored from one of `alone`
        (`_alone`) are left unrestricted.
        """
        static = read.members
        if static is None:
            return None
        con = record.con
        schema = record.schema
        labels = {**settled, ENTITY: static}
        tuples = record.dimensions.get(CONNECTION)
        if tuples is not None:
            labels[CONNECTION] = _tuples_of(tuples, static)
        if form.scenarios is None and SCENARIO in static.columns:
            static = static.project(star(exclude=[SCENARIO]))
        static = static.project(star(), _POS)
        static = _collapse_connections(static, read.connections, ctype, con)
        over_entity = [a for a in schema.attributes if schema.addresses(a, ENTITY)]
        carried = _taken(schema, ctype, over_entity)
        attributes: dict[str, AttributePlan] = {}
        exact: set[str] = set()
        for attr in carried:
            if attr not in flagged:
                continue
            flags = flagged[attr]
            mapped = self.schema.attr(ctype, attr)
            long = unpacked(
                schema,
                CONNECTION,
                self.schema.resolve(record, ctype, attr, labels, flagged, filter=False),
            )
            ports: Mapping[str, tuple[int | None, DuckDBPyRelation]]
            if CONNECTION in schema.attributes[attr].dims:
                ports = _port_columns(long, attr, read.connections, ctype, con)
            else:
                ports = {_INTERNAL_COLUMNS.get(attr, attr): (None, long)}
            for column, (_, rows) in ports.items():
                attributes[column] = AttributePlan(rows, flags)
                if mapped.compute is None and mapped.source[0] in alone:
                    exact.add(column)
        return form.component(static, attributes, exact)

    def attribute_of(self, ctype: str, column: str) -> tuple[str, int | None]:
        """The attribute that PyPSA's `column` of `ctype` is written as, with its port, or `None` where PyPSA's registry holds it at no port.

        The registry alone decides, so a one-port type's per-port column, such
        as a Generator's `efficiency`, is at port `0` even where a record holds
        it over `entity`. `NetworkPlan.columns` reads the record instead. The
        inverse of `column_of`.

        Notes
        -----
        - [ports](https://energy-models.github.io/datarecord/reference/tools/#ports)
        - [planning a build](https://energy-models.github.io/datarecord/reference/tools/#planning-a-build)
        """
        return _at_port(ctype, column) or (_INTERNAL_RESULTS.get(column, column), None)

    def column_of(self, ctype: str, attribute: str, port: int | None = None) -> str:
        """PyPSA's column of `ctype` that `attribute` at `port` is built into, the inverse of `attribute_of`.

        Raises
        ------
        ValueError
            If PyPSA's registry holds no `attribute` of `ctype` at `port`.

        Notes
        -----
        - [ports](https://energy-models.github.io/datarecord/reference/tools/#ports)
        - [planning a build](https://energy-models.github.io/datarecord/reference/tools/#planning-a-build)
        """
        if port is None:
            return _INTERNAL_COLUMNS.get(attribute, attribute)
        column = _port_table(ctype).column(attribute, port)
        if _at_port(ctype, column) != (attribute, port):
            raise ValueError(f"PyPSA's {ctype} has no {attribute!r} at port {port}")
        return column

    def to_datarecord(
        self,
        model: pypsa.Network,
        con: DuckDBPyConnection,
        *,
        results_only: bool = False,
        base: RecordLike | None = None,
    ) -> RecordLike:
        """Present a `Network` as the `Record` `write_layer` persists.

        The inverse of `build`: static and series values become long rows on
        `con`, port columns connection rows carrying their `bus`, buses and
        carriers the `bus` and `carrier` axes in PyPSA's order, `""` NULL,
        and each shape the `shape_{type}` property of the label it outlines.
        Outputs are attributes like any other. A static value is left out
        where it repeats what the record resolves to without it: over `base`,
        `base`'s value, else the default; over nothing, the default.

        With `results_only` the record is a thin layer over `base`: the
        outputs, at their default too, `base`'s output rows at the scenarios,
        buses, entities, global constraints and connections the network holds that it does not
        write again restated as NULL, and this solve's SubNetworks as the
        `sub_network` axis, unless it holds fewer buses or entities than
        `base`, whose SubNetworks it then leaves. A series is written at the
        network's snapshots, `base`'s standing at the others; over a
        multi-period `base`, a value over no snapshot is written for the
        entities active in the network's periods alone. `base` may be the
        selection the network was built from (`Record.select`): the layer is
        then over its record, each row at the labels it squeezes, one period
        squeezed writing at that period. Over the selection at one label of
        the record's dimension of its own, the network is that member, written as
        `PyPSACollection` writes a collection of it alone.

        Raises
        ------
        ValueError
            If `base` is missing with `results_only`. If a network over a
            multi-period `base` whose investment periods it does not carry is
            written without `results_only`, or as results carries none and
            `base` squeezes none. If a full export is written over a
            selection or over a record with a dimension of its own, or results over
            a record keeping one. If a deterministic network's results are
            written over a `base` holding scenarios, results over no
            `scenario` of fewer scenarios than the record holds. A label
            `base` lacks is refused at the write, where a row names it.
            On a full export: if types of one dimension carry a custom property
            with different dtypes, a custom column is named `shape_...` or
            like `snapshot`, `timestep`, `period`, `scenario`, `entity` or
            `connection`, or a Shape carries one; if a shape lacks
            `component`, `idx` or `type`, two share all three, one on a PyPSA
            type names no member the network writes, or one's `component`
            names a dimension PyPSA's schema declares; or if a custom text column
            named like a dimension holds a value naming no label of it.
        UnsupportedRecordError
            If two component types share a name.

        Notes
        -----
        - [ports](https://energy-models.github.io/datarecord/reference/tools/#ports)
        - [a label is unique within its dimension](https://energy-models.github.io/datarecord/reference/format/#labels)
        - [writing a whole record](https://energy-models.github.io/datarecord/reference/layers/)
        - [writing results](https://energy-models.github.io/datarecord/reference/tools/#writing-results)
        - [a collection](https://energy-models.github.io/datarecord/reference/tools/#a-collection)
        """
        _require_base(results_only, base)
        if not results_only and isinstance(base, Selection):
            msg = (
                "A full export is written over a record, not over a selection "
                "of one: its rows would miss the labels the selection squeezes"
            )
            raise ValueError(msg)
        own = [] if base is None else _own_dims(_root(base).schema)
        squeezed: dict[str, Any] = {}
        if isinstance(base, Selection):
            squeezed = {d: base.labels[d] for d in _squeezed(base)}
        if own and (not results_only or len(own) > 1 or own[0] not in squeezed):
            msg = (
                f"A network is not written over a record with a dimension of its own, "
                f"{own}, where its rows would reach every label: write its "
                f"results over the selection it was built from, "
                f"`record.select({own[0]}=label)`, or the collection with "
                "`PyPSACollection`"
            )
            raise ValueError(msg)
        if not results_only and base is not None and _multiperiod(base):
            periods = _axis_labels(base, PERIOD)
            if list(model.investment_periods) != periods:
                msg = (
                    f"A network of investment periods {list(model.investment_periods)} "
                    f"is written over a `base` of {periods} with "
                    "`results_only=True` only"
                )
                raise ValueError(msg)
        source = self._source(model, con, base, results_only)
        if not own:
            return source
        (dim,) = own
        return _StackedSource.of({squeezed[dim]: source}, dim, con, base)

    def _source(
        self,
        n: pypsa.Network,
        con: DuckDBPyConnection,
        base: RecordLike | None,
        results_only: bool,
    ) -> _NetworkSource:
        """`n` as a full export, over `base` where given, or as results over `base`, once it is checked writable.

        Results over a selection are written over it at every snapshot
        (`_untimed`), at the period it squeezes.

        Raises
        ------
        ValueError
            If `n` is deterministic and written as results over a `base` holding
            scenarios, has a series naming no component of its type
            (`_refuse_stray_series`), or as `check` refuses it.
        """
        _refuse_stray_series(n)
        clashing = _colliding_names(n)
        if clashing:
            raise UnsupportedRecordError(self.name, Requirements(names=clashing))
        if results_only and base is not None:
            axis = base.dimensions.get(SCENARIO)
            if axis is not None and axis.limit(1).fetchall() and not n.has_scenarios:
                msg = (
                    "A deterministic network's results are not written over a "
                    "`base` holding scenarios: NULL on `scenario`, they would "
                    "reach every scenario. Write them over the selection it was "
                    "built from, `record.select(scenario=label)`"
                )
                raise ValueError(msg)
            period = None
            if isinstance(base, Selection) and PERIOD in _squeezed(base):
                period = base.labels[PERIOD]
            source: _NetworkSource = _ResultsSource(n, con, _untimed(base), period)
        else:
            source = _NetworkSource(n, con, base)
        source.check()
        return source


def _port_names(c: pypsa.Components) -> dict[str, tuple[str, int]]:
    """Per-port attribute name -> `(stem, port)`, for this type's actual ports."""
    table = _port_table(c.name)
    registered = c.defaults.index
    return {
        name: (stem, port)
        for stem in sorted(_per_port_stems())
        for port in table.ports_of(c)
        if (name := table.column(stem, port)) in registered
    }


def _port_stems(c: pypsa.Components) -> dict[str, str]:
    """Per-port attribute name -> its stem, for this type's actual ports."""
    return {name: stem for name, (stem, _) in _port_names(c).items()}


def _attribute_spec(row: pd.Series, *, over: str) -> AttributeSpec:
    """One `c.defaults` row as the spec a record declares over `_static_dims`, a varying one over `snapshot` too."""
    dims = _static_dims(row.name, over)
    return AttributeSpec(
        dtype=_DTYPES.get(row["typ"], "str"),
        dims=dims | ({SNAPSHOT} if row["varying"] else set()),
        default=_default(row["default"]),
        unit=_text(row.get("unit")),
        description=_text(row.get("description")),
    )


def _port_spec(
    defaults: pd.DataFrame, stem: str, per_port: Mapping[str, str]
) -> AttributeSpec:
    """A per-port stem's spec over `connection`, from its first port's row, with no default where its ports' differ (`rate0`, `rate1`)."""
    columns = [name for name, of in per_port.items() if of == stem]
    spec = _attribute_spec(defaults.loc[columns[0]], over=CONNECTION)
    if len({_default(defaults.at[name, "default"]) for name in columns}) > 1:
        return spec.model_copy(update={"default": None})
    return spec


def _with_default_by(
    attributes: dict[str, AttributeSpec], by_type: dict[str, dict[str, Any]]
) -> dict[str, AttributeSpec]:
    """`attributes`, each given `default_by` over `ctype` where a type's default differs.

    Parameters
    ----------
    by_type
        Attribute name -> component type -> that type's registry default.

    Notes
    -----
    - [AttributeSpec](https://energy-models.github.io/datarecord/reference/schema/#attributes)
    """
    widened = dict(attributes)
    for name, defaults_of in by_type.items():
        spec = attributes[name]
        differing = {
            ct: v for ct, v in defaults_of.items() if not _same(v, spec.default)
        }
        if differing:
            widened[name] = spec.model_copy(
                update={"default_by": {BY_CTYPE: differing}}
            )
    return widened


def _property(name: str, spec: AttributeSpec) -> PropertySpec:
    """The property spec of registry input `name`; one of `_REFERS` names a label of its dimension, `""` none."""
    fields = spec.model_dump(exclude={"dims", "breakpoints"})
    if name in _REFERS:
        fields |= {
            "dtype": None,
            "one_of": _REFERS[name],
            "default": fields["default"] or None,
        }
    return PropertySpec(**fields)


class _Registry(NamedTuple):
    """What PyPSA's whole component registry declares."""

    #: The record schema every network exports against.
    schema: RecordSchema
    #: Per component type, the names it declares, which `_taken` keeps its values to.
    carries: dict[str, frozenset[str]]
    #: Every input, attribute or property of any subject, which no result may be named.
    inputs: frozenset[str]


@cache
def _registry() -> _Registry:
    """The record schema PyPSA's whole component registry declares, what each component type takes, and its inputs.

    Every network exports against this one schema. One spec per name
    record-wide: the first type declaring it gives the spec, a default
    differing per type is `default_by`, and a per-port column collapses to
    its stem over `connection`. `Bus`, `Carrier`, `SubNetwork`,
    `GlobalConstraint`, `LineType` and `TransformerType` members are labels
    of their own dimension (`_AXIS_TYPES`); a `Shape` declares nothing here, being a property
    of the label it outlines (`_outlined`).

    Notes
    -----
    - [where a value lives](https://energy-models.github.io/datarecord/reference/format/#where-a-value-lives)
    - [the schema](https://energy-models.github.io/datarecord/reference/schema/)
    - [writing results](https://energy-models.github.io/datarecord/reference/tools/#writing-results)
    - [results on connections](https://energy-models.github.io/datarecord/reference/tools/#results-on-connections)
    """
    import pypsa

    n = pypsa.Network()
    attributes: dict[str, AttributeSpec] = {
        name: AttributeSpec(
            dtype="float",
            dims=frozenset({weighting.dim}),
            description=weighting.description,
        )
        for name, weighting in _WEIGHTINGS.items()
    }
    carries: dict[str, frozenset[str]] = {}
    by_type: dict[str, dict[str, Any]] = {}
    exported = sorted(n.all_components - {_SHAPE})
    ctypes = [ctype for ctype in exported if ctype not in _AXIS_TYPES]
    for ctype in ctypes:
        c = n.components[ctype]
        defaults = c.defaults
        per_port = _port_stems(c)
        is_output = _output_attributes(c)
        carried: set[str] = set()
        for attr in defaults.index:
            if attr == "name" or attr in is_output:
                continue
            stem = per_port.get(attr, attr)
            if stem in carried or stem == BUS:
                continue
            carried.add(stem)
            if attr not in per_port:
                by_type.setdefault(stem, {})[c.name] = _default(
                    defaults.at[attr, "default"]
                )
            attributes.setdefault(
                stem,
                _port_spec(defaults, stem, per_port)
                if attr in per_port
                else _attribute_spec(defaults.loc[attr], over=ENTITY),
            )
        if carried:
            carries[c.name] = frozenset(carried)
    attributes = _with_default_by(attributes, by_type)
    properties = {
        ENTITY: {
            CTYPE: PropertySpec(
                one_of=CTYPE, description="What kind of entity an entity is."
            ),
            **{
                name: _property(name, attributes.pop(name))
                for name in _PROPERTIES[ENTITY]
            },
        }
    }
    for ctype, dim in _AXIS_TYPES.items():
        c = n.components[ctype]
        specs = {
            attr: _attribute_spec(c.defaults.loc[attr], over=dim)
            for attr in c.defaults.index
            if attr != "name" and attr not in _output_attributes(c)
        }
        held = tuple(specs) if ctype in _CATALOG_TYPES else _PROPERTIES[dim]
        properties[dim] = (
            {CARRIER: PropertySpec(one_of=CARRIER, description=_SUB_NETWORK_CARRIER)}
            if dim == SUB_NETWORK
            else {name: _property(name, specs.pop(name)) for name in held}
        )
        attributes |= specs
    inputs = frozenset(
        {*attributes, *(name for named in properties.values() for name in named)}
    )
    results: dict[str, AttributeSpec] = {}
    for ctype in exported:
        c = n.components[ctype]
        per_port = _port_stems(c)
        named = _result_attributes(c, inputs)
        for attr, name in sorted(named.items()):
            over = CONNECTION if attr in per_port else _dim_of(ctype)
            results.setdefault(name, _attribute_spec(c.defaults.loc[attr], over=over))
        if ctype not in _AXIS_TYPES and named:
            carries[ctype] = carries.get(ctype, frozenset()) | set(named.values())
    properties[CONNECTION] = {
        BUS: PropertySpec(one_of=BUS, description="The bus the port attaches to.")
    }
    schema = RecordSchema(
        dimensions={
            SNAPSHOT: Dimension(
                dtype="datetime",
                description="A point in the operational time series.",
            ),
            TIMESTEP: Dimension(
                dtype="datetime",
                description="A timestep of a multi-period network, within a period.",
            ),
            PERIOD: Dimension(
                dtype="int",
                unit="year",
                description="An investment period, labelled by its year.",
            ),
            SCENARIO: Dimension(
                dtype="str",
                description="One realisation of a stochastic problem.",
            ),
            ENTITY: Dimension(dtype="str", description="An entity."),
            CTYPE: Dimension(one_of=ctypes, description="A kind of entity."),
            BUS: Dimension(dtype="str", description="A node of the network."),
            CARRIER: Dimension(
                dtype="str", description="An energy carrier or technology."
            ),
            SUB_NETWORK: Dimension(
                dtype="str",
                description="A connected part of the network, as PyPSA numbers them.",
            ),
            GLOBAL_CONSTRAINT: Dimension(
                dtype="str", description="A constraint over the whole network."
            ),
            LINE_TYPE: Dimension(dtype="str", description="A standard type of line."),
            TRANSFORMER_TYPE: Dimension(
                dtype="str", description="A standard type of transformer."
            ),
            PORT: Dimension(
                dtype="int",
                description=(
                    "The number of a port, as in PyPSA's `bus0`, `bus1`, ..., "
                    "with a one-port type's `bus` at port 0."
                ),
            ),
            CONNECTION: Dimension(
                over={ENTITY: ENTITY, PORT: PORT},
                description="A port of an entity, attached to the bus `connection.bus`.",
            ),
        },
        properties=properties,
        attributes=attributes | results,
        partial=frozenset({ENTITY, BUS, GLOBAL_CONSTRAINT, PORT, SCENARIO, CONNECTION}),
    )
    return _Registry(schema, carries, inputs)


def _taken(schema: RecordSchema, ctype: str, names: Iterable[str]) -> list[str]:
    """Those of `names` a `ctype` takes, in order: what no other type claims, or its own.

    A type claims its registry names and the custom columns its network was
    exported with (`meta`); a name no type claims reaches every type.

    Notes
    -----
    - [consuming a record](https://energy-models.github.io/datarecord/reference/tools/#a-value-its-type-does-not-take)
    """
    custom = schema.meta.get(_CUSTOM) or {}
    claimed = {
        t: carried | frozenset(custom.get(t, ()))
        for t, carried in _registry().carries.items()
    }
    everyone = frozenset().union(*claimed.values(), *map(frozenset, custom.values()))
    own = claimed.get(ctype, frozenset(custom.get(ctype, ())))
    return [n for n in names if n in own or n not in everyone]


@dataclass(frozen=True)
class _NetworkSource:
    """A `pypsa.Network` presented as a `Record`, nothing unpivoted until a key is looked up.

    Notes
    -----
    - [the record format](https://energy-models.github.io/datarecord/reference/format/)
    """

    n: pypsa.Network
    #: The connection the wide->long melt runs on.
    con: DuckDBPyConnection
    #: The record this export is written over, `None` for one over nothing.
    base: RecordLike | None

    #: Whether a static value or series repeating what the record resolves without it is left out (`_changing`, `_differing`).
    _LEAVES_OUT_REPEATS: ClassVar[bool] = True

    @cached_property
    def _own_statics(self) -> dict[str, pd.DataFrame]:
        """Each type's `_own_static` by its name, as `_own` fills it."""
        return {}

    def _own(self, c: pypsa.Components) -> pd.DataFrame:
        """`c`'s `_own_static`, built once per type: an export reads it per attribute."""
        if c.name not in self._own_statics:
            self._own_statics[c.name] = _own_static(c)
        return self._own_statics[c.name]

    @cached_property
    def _members(self) -> dict[str, pd.DataFrame]:
        """Each `_AXIS_TYPES` and component type's members beyond PyPSA's library (`_own_static`) as labels of its dimension, with the properties of that dimension it has columns for and its bus columns, by type, component types in PyPSA's order.

        Raises
        ------
        ValueError
            If a member's properties or buses differ by scenario (`_unscoped`).
        """
        members = {}
        entities = [c.name for c in self.n.components if _as_entities(c)]
        for ctype in [*_AXIS_TYPES, *entities]:
            c, dim = self.n.c[ctype], _dim_of(ctype)
            static = self._own(c)
            columns = [p for p in self.schema.properties[dim] if p in static.columns]
            frame = static[[*columns, *_port_table(ctype).buses(c).values()]]
            frame = frame.rename_axis(index={"name": dim}).reset_index()
            frame = _none_for_empty(frame, columns)
            members[ctype] = _unscoped(frame, [dim], ctype, self.con)
        return members

    @cached_property
    def custom(self) -> _Custom:
        """The network's custom static columns, placed (`_Custom.of`)."""
        return _Custom.of(self.n)

    @cached_property
    def _shapes(self) -> dict[str, pd.DataFrame]:
        """The network's shapes as properties of the labels they outline (`_outlined`)."""
        return _outlined(self.n, self.con)

    @cached_property
    def _shape_dims(self) -> list[str]:
        """The dimensions the network's shapes make, those PyPSA's schema lacks."""
        declared = _registry().schema.dimensions
        return [dim for dim in self._shapes if dim not in declared]

    def check(self) -> None:
        """Refuse a network a full export cannot write: a property of a label or entity differing by scenario (`_unscoped`), its shapes as `_outlined` refuses them, or a custom property referring to a dimension with a value naming no label of it.

        Raises
        ------
        ValueError
            If any is found.

        Notes
        -----
        - [custom columns](https://energy-models.github.io/datarecord/reference/tools/#custom-columns)
        """
        _ = self._axes, self._entity_frame  # forced, so `_members` refuses at the call
        schema = self.schema
        for subject, typed in self.custom.properties.items():
            for name in typed:
                dim = schema.properties[subject][name].one_of
                if dim is None:
                    continue
                values = self.properties[subject].project(col(name)).df()[name]
                axis = self.dimensions.get(dim)
                labels = (
                    schema.dimensions[dim].one_of or ()
                    if axis is None
                    else {label for (label,) in axis.fetchall()}
                )
                unknown = sorted(set(values.dropna()) - set(labels))
                if unknown:
                    msg = (
                        f"`{subject}.{name}` names {unknown}, no label of `{dim}`: "
                        "a custom text column named like a dimension refers to it"
                    )
                    raise ValueError(msg)

    @cached_property
    def schema(self) -> RecordSchema:
        """The registry's schema, widened by this network's shapes, custom columns, multi-period `snapshot` and `meta`, then by `base`'s properties.

        A custom text property named like a dimension refers to it.

        Notes
        -----
        - [the schema](https://energy-models.github.io/datarecord/reference/schema/)
        - [custom columns](https://energy-models.github.io/datarecord/reference/tools/#custom-columns)
        - [geometry](https://energy-models.github.io/datarecord/reference/tools/#geometry)
        - [property columns a layer omits](https://energy-models.github.io/datarecord/reference/layers/#property-columns-a-layer-omits)
        """
        base = _registry().schema
        dimensions = dict(base.dimensions)
        properties = dict(base.properties)
        if PERIOD in self._snapshots:
            dimensions[SNAPSHOT] = Dimension(
                over=[PERIOD, TIMESTEP],
                description="A timestep of a multi-period network in its period.",
            )
        for dim, frame in self._shapes.items():
            if dim not in dimensions:
                dimensions[dim] = Dimension(dtype="str", description=_SHAPE_DIM)
            geometry = PropertySpec(dtype="str", description=_GEOMETRY)
            outlines = {name: geometry for name in frame.columns if name != dim}
            properties[dim] = properties.get(dim, {}) | outlines
        custom = self.custom
        for dim, typed in custom.properties.items():
            properties[dim] = properties[dim] | {
                name: PropertySpec(one_of=name)
                if dtype == "str" and name in dimensions
                else PropertySpec(dtype=dtype)
                for name, dtype in typed.items()
                if name not in properties[dim]
            }
        if self.base is not None:
            for dim, held in self.base.schema.properties.items():
                if dim in dimensions:
                    properties[dim] = held | properties.get(dim, {})
        return _rebuilt(
            base,
            dimensions=dimensions,
            properties=properties,
            attributes=custom.attributes | dict(base.attributes),
            meta={
                "format": "pypsa-parquet",
                "attributes": _collect_network_attributes(self.n),
                _CUSTOM: {
                    ctype: sorted(columns)
                    for ctype, columns in custom.columns.items()
                    if _dim_of(ctype) == ENTITY
                },
                "meta": self.n.meta,
                "crs": self.n.crs.to_string(),
            },
        )

    @cached_property
    def _snapshots(self) -> pd.DataFrame:
        """`n.snapshots` in PyPSA's order, a column per level: `snapshot`, or a multi-period network's `period` and `timestep`."""
        return self.n.snapshots.to_frame(index=False)

    @cached_property
    def _snapshot_rel(self) -> DuckDBPyRelation:
        """`_snapshots` as the `snapshot` axis, typed as declared."""
        return self._snapshot_positions.project(col(SNAPSHOT))

    @cached_property
    def _snapshot_positions(self) -> DuckDBPyRelation:
        """`_snapshot_rel` with each label's 1-based position in `n.snapshots` as `_pos`."""
        positions = np.arange(1, len(self._snapshots) + 1)
        rel = self.con.from_df(self._snapshots.assign(_pos=positions))
        return cast_declared(
            self.schema, rel.project(self._snapshot_column, col("_pos")), SNAPSHOT
        )

    @cached_property
    def _snapshot_labels(self) -> DuckDBPyRelation:
        """One row holding the labels of `_snapshot_rel` in PyPSA's order as the list `_labels`."""
        return self._snapshot_positions.aggregate(
            f"list({SNAPSHOT} ORDER BY _pos) AS _labels"
        )

    @cached_property
    def _snapshot_column(self) -> Expression:
        """The one `snapshot` column the schema declares, over the columns of `_snapshots`."""
        if SNAPSHOT not in self.schema.multi_dimensions:
            return col(SNAPSHOT)
        return packed(self.schema, SNAPSHOT, self._snapshots.columns, {}).alias(
            SNAPSHOT
        )

    @cached_property
    def _sub_networks(self) -> pd.DataFrame:
        """`n.sub_networks` as the `sub_network` axis, each label with its carrier."""
        return self._labels("SubNetwork")

    @cached_property
    def _axes(self) -> dict[str, pd.DataFrame]:
        """Every labelled axis with its properties, by dimension, in PyPSA's order; empty where the network has none.

        A carrier named but not in `n.carriers` is added after those listed,
        its properties NULL. The ports run from `0` to the highest a connection
        has, at least `1`, so a connection staged at port `0` or `1` names a
        label the axis has.
        """
        snapshots = self._snapshots
        timesteps = (
            snapshots[[TIMESTEP]].drop_duplicates(ignore_index=True)
            if TIMESTEP in snapshots
            else pd.DataFrame(columns=[TIMESTEP])
        )
        buses = self._labels("Bus")
        listed = self._labels("Carrier")
        named = [
            frame[CARRIER]
            for frame in (buses, self._sub_networks, self._entity_frame)
            if CARRIER in frame
        ]
        unlisted = (
            pd.concat(named).dropna().drop_duplicates()
            if named
            else pd.Series([], dtype=object)
        )
        unlisted = unlisted[~unlisted.isin(listed[CARRIER])]
        added = pd.DataFrame({CARRIER: unlisted.to_numpy()})
        return {
            SNAPSHOT: snapshots,
            TIMESTEP: timesteps,
            PERIOD: self.n.investment_periods.to_frame(index=False),
            SCENARIO: self.n.scenario_weightings.index.to_frame(index=False),
            BUS: buses,
            CARRIER: pd.concat([listed, added], ignore_index=True),
            SUB_NETWORK: self._sub_networks,
            GLOBAL_CONSTRAINT: self._labels("GlobalConstraint"),
            PORT: pd.DataFrame({PORT: range(max([1, *self._connections[PORT]]) + 1)}),
            **{dim: self._labels(ctype) for ctype, dim in _CATALOG_TYPES.items()},
            **{dim: self._shapes[dim] for dim in self._shape_dims},
        }

    @property
    def dimensions(self) -> LazyRelations:
        """Every axis this network holds as keys, `entity` and the multi-dimension `connection` among them."""
        present = tuple(d for d, frame in self._axes.items() if len(frame) > 0)

        def axis(dim: str) -> DuckDBPyRelation:
            if dim == CONNECTION:
                return self._connection_frame.project(col(CONNECTION))
            if dim == SNAPSHOT:
                return self._snapshot_rel
            frame = self._entity_frame if dim == ENTITY else self._axes[dim]
            return cast_declared(self.schema, self.con.from_df(frame[[dim]]), dim)

        return LazyRelations((*present, ENTITY, CONNECTION), axis)

    def _labels(self, ctype: str) -> pd.DataFrame:
        """One `_AXIS_TYPES` type's `_members`, with the geometries of the shapes outlining them."""
        return self._with_shapes(self._members[ctype], _AXIS_TYPES[ctype])

    def _with_shapes(self, frame: pd.DataFrame, dim: str) -> pd.DataFrame:
        """`frame`, labels of `dim` in order, with the geometries of those shapes outline (`_outlined`)."""
        shapes = self._shapes.get(dim)
        return frame if shapes is None else frame.merge(shapes, on=dim, how="left")

    @cached_property
    def _entity_frame(self) -> pd.DataFrame:
        """Every component type's members and their properties, typed by `ctype`.

        Notes
        -----
        - [a label is unique within its dimension](https://energy-models.github.io/datarecord/reference/format/#labels)
        """
        frames = [
            self._members[c.name]
            .drop(columns=[*_port_table(c.name).buses(c).values()])
            .assign(**{CTYPE: c.name})
            for c in self.n.components
            if _as_entities(c)
        ]
        if not frames:
            return pd.DataFrame(columns=[ENTITY, CTYPE])
        merged = self._with_shapes(pd.concat(frames, ignore_index=True), ENTITY)
        lead = [ENTITY, CTYPE]
        return merged[[*lead, *(c for c in merged.columns if c not in lead)]]

    @cached_property
    def _connections(self) -> pd.DataFrame:
        """Every type's connections as flat `(entity, port, bus)` rows, one per port with a bus.

        Notes
        -----
        - [ports](https://energy-models.github.io/datarecord/reference/tools/#ports)
        """
        frames = []
        for ctype, members in self._members.items():
            for port, column in _port_table(ctype).buses(self.n.c[ctype]).items():
                attached = members[members[column].astype(str) != ""]
                rows = attached[[ENTITY, column]].rename(columns={column: BUS})
                frames.append(rows.assign(**{PORT: port})[[ENTITY, PORT, BUS]])
        if not frames:
            return pd.DataFrame(columns=[ENTITY, PORT, BUS])
        return pd.concat(frames, ignore_index=True)

    @cached_property
    def _connection_frame(self) -> DuckDBPyRelation:
        """`_connections` as the `connection` axis, `connection.bus` beside it."""
        flat = self.con.from_df(self._connections)
        return flat.project(
            packed(self.schema, CONNECTION, flat.columns, {}).alias(CONNECTION),
            star(exclude=[ENTITY, PORT]),
        )

    def _as_long_rel(
        self,
        c: pypsa.Components,
        attr: str,
        *,
        held: _BaseRows | None,
        drop_defaults: bool,
    ) -> DuckDBPyRelation | None:
        """`attr` as long rows `(entity, snapshot, scenario, value)`, `None` where it has none.

        A series is melted, a static scalar a NULL-snapshot row, each left
        out where it repeats what `held` resolves to without it
        (`_differing`, `_changing`).

        Parameters
        ----------
        held
            `base`'s rows to compare with, `None` to keep every row.
        drop_defaults
            Whether a static value at its type's default is left out where
            `held` has no row for it.

        Raises
        ------
        AttributeError
            If `attr` is neither varying, an output nor a static column of `c`.

        Notes
        -----
        - [wide and long rows](https://energy-models.github.io/datarecord/reference/data-model/#wide-and-long-rows)
        """
        varying = attr in c.dynamic or (
            attr in c.defaults.index and bool(c.defaults.at[attr, "varying"])
        )
        if (
            not varying
            and attr not in _output_attributes(c)
            and attr not in c.static.columns
        ):
            msg = f"'{attr}' of '{c.name}' components has no long representation."
            raise AttributeError(msg)

        parts: list[DuckDBPyRelation | None] = []
        excluded: pd.Index = pd.Index([])
        if varying:
            parts.append(self._melt_dynamic(c, attr, held=held))
            excluded = c.dynamic[attr].columns
        static_backed = attr in c.defaults.index and bool(c.defaults.at[attr, "static"])
        if not varying or static_backed:
            parts.append(
                self._scalar_rel(
                    c,
                    attr,
                    excluded,
                    held=held,
                    drop_defaults=drop_defaults,
                )
            )
        return _union_all(parts)

    def _melt_dynamic(
        self,
        c: pypsa.Components,
        attr: str,
        *,
        held: _BaseRows | None,
    ) -> DuckDBPyRelation | None:
        """Melt one varying attribute's wide dynamic frame to long rows, `None` where it has no columns left.

        A column repeating `held`'s series is left out (`_differing`).

        The frame becomes one long arrow table, entity by entity, its values
        a view of the frame where its layout allows. Each batch holds whole
        entities, about a row group of values, so DuckDB converts the batches
        in parallel and a parquet row group holds a handful of entity names
        in runs.

        A value's 1-based position in its series indexes `_snapshot_labels`,
        so a label never becomes an SQL identifier or literal and is typed as
        declared. A NaN cell is a NULL row.

        Notes
        -----
        - [why DuckDB must be able to estimate each relation](https://energy-models.github.io/datarecord/about/storage/#why-duckdb-must-be-able-to-estimate-each-relation)
        """
        wide = c.dynamic[attr]
        if held is not None and not wide.empty:
            coordinates = self._series_coordinates(wide.columns, _dim_of(c.name))
            wide = wide.loc[:, self._differing(held.rel, wide.to_numpy(), coordinates)]
        if wide.empty:
            return None
        labels = _series_labels(wide.columns)
        steps, width = wide.shape
        per = max(1, _MELT_BATCH // steps)
        column = pa.array(np.repeat(np.arange(per, dtype=np.int32), steps))
        positions = pa.array(np.tile(np.arange(1, steps + 1, dtype=np.int32), per))
        # PyPSA's float64 frame is one F-contiguous block: a zero-copy view, not a round trip
        values = pa.array(wide.to_numpy().T.reshape(-1), from_pandas=True)
        batches = [
            _melt_batch(
                {k: v[start : start + per] for k, v in labels.items()},
                steps,
                column,
                positions,
                values.slice(start * steps),
            )
            for start in range(0, width, per)
        ]
        melted = self.con.from_arrow(pa.Table.from_batches(batches))
        scenario = col(SCENARIO) if SCENARIO in labels else lit(None)
        return melted.cross(self._snapshot_labels).project(
            col(ENTITY).cast(sqltypes.VARCHAR).alias(ENTITY),
            fn.list_extract(col("_labels"), col("_pos")).alias(SNAPSHOT),
            scenario.cast(sqltypes.VARCHAR).alias(SCENARIO),
            col("value"),
        )

    def _series_coordinates(self, columns: pd.Index, dim: str) -> DuckDBPyRelation:
        """The coordinate of each column of a dynamic frame of `dim`'s type on every dimension but `snapshot`, with its 1-based position as `_col`: its label of `dim`, and its scenario where stochastic."""
        labels = _series_labels(columns)
        frame = pd.DataFrame({**labels, "_col": np.arange(1, len(columns) + 1)})
        column = col(ENTITY).cast(sqltypes.VARCHAR).alias(dim)
        scenario = [col(SCENARIO)] if SCENARIO in labels else []
        return self.con.from_df(frame).project(column, *scenario, col("_col"))

    def _differing(
        self,
        held: DuckDBPyRelation,
        values: np.ndarray,
        coordinates: DuckDBPyRelation,
    ) -> np.ndarray:
        """Whether each column of `values`, a series over `n.snapshots` in order, differs from `base`'s series in `held`.

        A column is matched on its row of `coordinates`, by its 1-based position
        `_col`, NULL equal to NULL. It differs where `base` holds no row at
        one of the network's snapshots or another value there, NULL equal to
        NaN, and wholly where `held` lacks such a coordinate. `base`'s rows at
        other snapshots, or at a coordinate `coordinates` lacks, are not compared.

        Notes
        -----
        - [partial](https://energy-models.github.io/datarecord/reference/layers/#partial)
        - [writing results](https://energy-models.github.io/datarecord/reference/tools/#writing-results)
        """
        steps, width = values.shape
        on = [c for c in coordinates.columns if c != "_col"]
        if not {SNAPSHOT, *on} <= set(held.columns):
            return np.ones(width, dtype=bool)
        unset = [
            col(c).isnull()
            for c in held.columns
            if c not in {*on, SNAPSHOT, "attribute", "value"}
        ]
        series = held.filter(ex_all([col(SNAPSHOT).isnotnull(), *unset]))
        series = series.set_alias("h")
        matched = join_on(
            series, coordinates.set_alias("c"), [null_safe("h", "c", on)] if on else []
        )
        positions = self._snapshot_positions.set_alias("s")
        placed = matched.join(
            positions, col("h", SNAPSHOT) == col("s", SNAPSHOT)
        ).project(
            (col("s", "_pos") - lit(1)).cast(sqltypes.INTEGER).alias("_pos"),
            (col("c", "_col") - lit(1)).cast(sqltypes.INTEGER).alias("_col"),
            col("h", "value").cast(sqltypes.DOUBLE).alias("value"),
        )
        seen = np.zeros(width, dtype=np.int64)
        apart = np.zeros(width, dtype=bool)
        for batch in placed.fetch_record_batch():
            at = batch["_col"].to_numpy()
            network = values[batch["_pos"].to_numpy(), at]
            held_values = batch["value"].to_numpy(zero_copy_only=False)
            nan = np.isnan(network) & np.isnan(held_values)
            apart[at[(network != held_values) & ~nan]] = True
            seen += np.bincount(at, minlength=width)
        return apart | (seen < steps)

    def _scalar_rel(
        self,
        c: pypsa.Components,
        attr: str,
        exclude: pd.Index,
        *,
        held: _BaseRows | None,
        drop_defaults: bool,
    ) -> DuckDBPyRelation | None:
        """NULL-snapshot long rows from `attr`'s static scalars (`_scalar_rows`), `None` where none remain.

        A custom column has no default of its type to compare with.
        """
        static = _shared_across_scenarios(_scalar_rows(self._own(c)[attr], exclude))
        undeclared = static
        if drop_defaults and attr in c.defaults.index:
            undeclared = _drop_default_rows(static, c.defaults.at[attr, "default"])
        if held is None:
            static = undeclared
        else:
            static = self._changing(held, _dim_of(c.name), static, undeclared.index)
        if static.empty:
            return None
        snapshot = self.schema.duck_type(self.schema.dimensions[SNAPSHOT])
        return self.con.from_df(static).project(
            col(ENTITY),
            lit(None).cast(snapshot).alias(SNAPSHOT),
            col(SCENARIO),
            col("value"),
        )

    def _changing(
        self,
        held: _BaseRows,
        dim: str,
        rows: pd.DataFrame,
        undeclared: pd.Index,
    ) -> pd.DataFrame:
        """`rows` but those repeating what `held` resolves to without them.

        A label of `dim` that `held` has rows for is compared with each of
        them at the row's scenario or none, at any for a row at none, and left
        out only where each is static and equal, NULL equal to NULL; a row at
        none also only where those reach every scenario (`_held_everywhere`)
        or it is at its default. Any other row is kept where its index is in
        `undeclared`, those not at their declared default
        (`_drop_default_rows`).

        Notes
        -----
        - [writing results](https://energy-models.github.io/datarecord/reference/tools/#writing-results)
        """
        keep = pd.Series(rows.index.isin(undeclared), index=rows.index)
        static = held.static(dim)
        if static is None:
            return rows[keep]
        pairs = rows.reset_index().merge(static, on=ENTITY, suffixes=("", "_base"))
        scenario, scenario_base = pairs[SCENARIO], pairs[f"{SCENARIO}_base"]
        at = scenario.isna() | scenario_base.isna() | (scenario == scenario_base)
        pairs = pairs[at]
        value, value_base = pairs["value"], pairs["value_base"]
        equal = (value == value_base) | (value.isna() & value_base.isna())
        repeats = (pairs["static"] & equal).groupby(pairs["index"]).all()
        shared = rows.loc[repeats.index, SCENARIO].isna()
        at_default = ~repeats.index.isin(undeclared)
        everywhere = self._held_everywhere(pairs[f"{SCENARIO}_base"], pairs["index"])
        keep[repeats.index] = ~(repeats & (~shared | at_default | everywhere))
        return rows[keep]

    def _held_everywhere(self, scenario: pd.Series, by: pd.Series) -> pd.Series:
        """Whether, for each group of `by`, `base`'s rows at `scenario` reach every scenario of the network: one at none, or one at each.

        A row `_shared_across_scenarios` folds repeats `base` only there; at
        a scenario `base` holds no row it resolves to the default instead.
        """
        labels = self.n.scenarios.astype(str) if self.n.has_scenarios else []
        held = scenario[scenario.isin(labels)].groupby(by).nunique()
        each = held.reindex(by.unique(), fill_value=0).eq(len(labels))
        return scenario.isna().groupby(by).any() | each

    @cached_property
    def _held_rows_by(self) -> dict[tuple[str, int | None], _BaseRows | None]:
        """`_held_rows` by its arguments, resolved once for each comparison with them."""
        return {}

    def _held_rows(self, attribute: str, port: int | None) -> _BaseRows | None:
        """`base`'s rows of `attribute`, at a `port` its connections' there as plain `entity` rows; `None` where it holds none or there is no `base`."""
        key = (attribute, port)
        if key not in self._held_rows_by:
            rel = None if self.base is None else self.base.attributes.get(attribute)
            if rel is not None and port is not None:
                rel = _entity_rows_at(rel, port)
            self._held_rows_by[key] = None if rel is None else _BaseRows(rel)
        return self._held_rows_by[key]

    @property
    def attributes(self) -> LazyRelations:
        """Every input that is no property, the weightings of each axis the network holds among them, and every result with rows."""
        names = self._attribute_names
        results = self._result_rels

        def frame(attr: str) -> DuckDBPyRelation:
            if attr in results:
                return results[attr]
            return self._long_frame(attr, names[attr])

        return LazyRelations((*names, *results), frame)

    @cached_property
    def _attribute_names(self) -> dict[str, list[str]]:
        """Input attribute -> the exported types carrying it."""
        names: dict[str, list[str]] = {}
        for c in self.n.components:
            if not _exported(c) or c.name == _SHAPE:
                continue
            for attr in self._record_attributes(c):
                names.setdefault(attr, []).append(c.name)
        for attribute, weighting in _WEIGHTINGS.items():
            if len(self._weighting_table(weighting.dim)):
                names[attribute] = []
        return names

    def _weighting_table(self, dim: str) -> pd.DataFrame:
        """PyPSA's weighting frame of `dim` by label, a snapshot's by the levels of `_snapshots`, empty where the network lacks the axis."""
        if dim == SNAPSHOT:
            levels = pd.MultiIndex.from_frame(self._snapshots)
            return self.n.snapshot_weightings.set_axis(levels)
        if dim == PERIOD:
            return self.n.investment_period_weightings
        return self.n.scenario_weightings

    def _weighting_frame(self, attribute: str) -> DuckDBPyRelation:
        """One axis weighting as long rows over its axis, none where it is a series repeating `base`'s (`_differing`)."""
        weighting = _WEIGHTINGS[attribute]
        table = self._weighting_table(weighting.dim)
        weights = table[weighting.column].rename("value").reset_index()
        if weighting.dim == SNAPSHOT:
            values = weights[["value"]].to_numpy(dtype=float)
            one = self.con.from_df(pd.DataFrame({"_col": [1]}))
            held = self._held_rows(attribute, None)
            if held is not None and not self._differing(held.rel, values, one)[0]:
                weights = weights.iloc[:0]
        at = (
            self._snapshot_column
            if weighting.dim == SNAPSHOT
            else star(exclude=["value"])
        )
        return self.con.from_df(weights).project(
            at,
            lit(attribute).alias("attribute"),
            lit(None).alias("breakpoint"),
            col("value").cast(sqltypes.DOUBLE).alias("value"),
        )

    @cached_property
    def _output_names(self) -> dict[str, list[str]]:
        """Result attribute -> the exported types declaring it, as the schema does."""
        names: dict[str, list[str]] = {}
        for ctype, results in self._results.items():
            for attr in sorted(set(results.values())):
                names.setdefault(attr, []).append(ctype)
        return names

    @cached_property
    def _result_rels(self) -> dict[str, DuckDBPyRelation]:
        """Result attribute -> its long rows across types, where any type has rows.

        Notes
        -----
        - [writing results](https://energy-models.github.io/datarecord/reference/tools/#writing-results)
        """
        return {
            attr: rel
            for attr, ctypes in self._output_names.items()
            if (rel := self._output_rel(attr, ctypes)) is not None
        }

    @cached_property
    def _results(self) -> dict[str, dict[str, str]]:
        """Exported type -> its `_result_attributes`."""
        inputs = _registry().inputs
        return {
            c.name: _result_attributes(c, inputs)
            for c in self.n.components
            if _exported(c)
        }

    @property
    def properties(self) -> LazyRelations:
        """The keys and property columns of the entities, labelled axes and connections."""
        axes = [*_AXIS_TYPES.values(), *self._shape_dims]
        labelled = [d for d in axes if len(self._axes[d])]
        subjects = (ENTITY, *labelled, CONNECTION)

        def frame(subject: str) -> DuckDBPyRelation:
            if subject == CONNECTION:
                rel = self._connection_frame
            elif subject == ENTITY:
                rel = self.con.from_df(self._entity_frame)
            else:
                rel = self.con.from_df(self._axes[subject])
            declared = {subject, *self.schema.properties[subject]}
            kept = rel.project(*(col(c) for c in rel.columns if c in declared))
            return cast_declared(self.schema, kept, subject)

        return LazyRelations(subjects, frame)

    def flags(self, **categories: str | Sequence[str]) -> dict[str, Flags]:
        """The flags of this network's rows read as one layer, as a record written from it answers.

        Notes
        -----
        - [Flags](https://energy-models.github.io/datarecord/reference/record/#flags)
        """
        return self._fold.flags(**categories)

    @cached_property
    def _fold(self) -> Fold:
        return Fold.as_one_layer(self)

    # -- key sets -----------------------------------------------------------

    def _record_attributes(self, c: pypsa.Components) -> list[str]:
        """`c`'s inputs that are no property, per-port ones as their stem, its custom columns placed as attributes among them.

        Notes
        -----
        - [ports](https://energy-models.github.io/datarecord/reference/tools/#ports)
        """
        defaults = c.defaults
        placed = self.schema.properties[_dim_of(c.name)]
        skipped = {"name", *_output_attributes(c), *placed}
        per_port = _port_stems(c)
        stems: list[str] = []
        custom = [name for name in _custom_names(c) if name not in placed]
        for attr in [*defaults.index, *custom]:
            if attr in skipped:
                continue
            if attr in defaults.index and not (
                defaults.at[attr, "varying"] or attr in c.static.columns
            ):
                continue
            stem = per_port.get(attr, attr)
            if stem != BUS and stem not in stems:
                stems.append(stem)
        return stems

    # -- frames -------------------------------------------------------------

    def _tagged_long_rel(
        self,
        c: pypsa.Components,
        attribute: str,
        column: str,
        port: int | None,
        *,
        drop_defaults: bool,
    ) -> DuckDBPyRelation | None:
        """PyPSA's `column` as long rows of `attribute`, keyed by `c`'s dimension, or at a `port` by the connection there of each entity with a bus; `None` where it has none.

        A static value repeating what `base` resolves is left out (`_as_long_rel`).

        Notes
        -----
        - [ports](https://energy-models.github.io/datarecord/reference/tools/#ports)
        """
        compared = self._LEAVES_OUT_REPEATS
        rel = self._as_long_rel(
            c,
            column,
            held=self._held_rows(attribute, port) if compared else None,
            drop_defaults=drop_defaults and compared,
        )
        if rel is None:
            return None
        tags = [lit(attribute).alias("attribute"), lit(None).alias("breakpoint")]
        if port is None:
            dim = _dim_of(c.name)
            return rel.select(
                *(
                    col(name).alias(dim) if name == ENTITY else col(name)
                    for name in rel.columns
                ),
                *tags,
            )
        connections = self._connections
        at_port = connections.loc[connections[PORT] == port, [ENTITY]]
        attached = self.con.from_df(at_port).project(
            col(ENTITY).cast(sqltypes.VARCHAR).alias(ENTITY)
        )
        return (
            rel.set_alias("v")
            .join(
                attached.set_alias("b"),
                col("v", ENTITY) == col("b", ENTITY),
                how="semi",
            )
            .project(
                *(col(name) for name in rel.columns if name != ENTITY),
                *tags,
                packed(self.schema, CONNECTION, [ENTITY], {PORT: port}).alias(
                    CONNECTION
                ),
            )
        )

    def _long_frame(self, attribute: str, ctypes: list[str]) -> DuckDBPyRelation:
        """One input's long rows across `ctypes`, typed as declared where none has rows.

        Notes
        -----
        - [wide and long rows](https://energy-models.github.io/datarecord/reference/data-model/#wide-and-long-rows)
        """
        if attribute in _WEIGHTINGS:
            return self._weighting_frame(attribute)
        rels = []
        for ctype in ctypes:
            c = self.n.c[ctype]
            ports: dict[str, int | None] = {
                name: port
                for name, (stem, port) in _port_names(c).items()
                if stem == attribute
            }
            if not ports and (
                attribute in c.defaults.index or attribute in c.static.columns
            ):
                ports = {attribute: None}
            rels += [
                self._tagged_long_rel(
                    c, attribute, name, port, drop_defaults=port is None
                )
                for name, port in ports.items()
            ]
        columns = list(self.schema.long_columns_for(attribute))
        rel = _union_all(rels)
        if rel is not None:
            return rel.select(*map(col, columns))
        return empty_relation(
            self.con,
            **{c: self.schema.column_type(c) or sqltypes.VARCHAR for c in columns},
        )

    def _output_rel(self, attribute: str, ctypes: list[str]) -> DuckDBPyRelation | None:
        """One result's long rows across `ctypes`, as declared; `None` where none has rows."""
        rels = []
        for ctype in ctypes:
            c = self.n.c[ctype]
            ports = _port_names(c)
            for column, name in sorted(self._results[ctype].items()):
                if name != attribute:
                    continue
                port = ports[column][1] if column in ports else None
                rels.append(
                    self._tagged_long_rel(c, name, column, port, drop_defaults=True)
                )
        rel = _union_all(rels)
        if rel is None:
            return None
        held = _registry().schema.long_columns_for(attribute)
        return rel.select(*map(col, held)).select(
            *self._as_declared(attribute, self.schema.long_columns_for(attribute))
        )

    def _as_declared(self, attribute: str, columns: Iterable[str]) -> list[Expression]:
        """`columns` of `attribute`'s rows, each PyPSA's schema lacks NULL: the network's value at every label."""
        held = _registry().schema.long_columns_for(attribute)

        def everywhere(dim: str) -> Expression:
            declared = self.schema.duck_type(self.schema.dimensions[dim])
            return lit(None).cast(declared).alias(dim)

        return [col(c) if c in held else everywhere(c) for c in columns]


@dataclass(frozen=True)
class _ResultsSource(_NetworkSource):
    """A solved `pypsa.Network`'s results, as a thin layer over `base`.

    Its results, at their default too, `base`'s result rows at labels it
    holds that it does not write again as NULL, and the `sub_network` axis
    restated whole, unless `_left_to_base`. A series is restated whole, as
    `snapshot` is outside `partial`, `base`'s values standing at the snapshots
    the network lacks (`_elsewhere`); over a multi-period `base` a value over
    no snapshot is written for the entities active in the network's periods
    alone (`_live_entities`). Over a selection, every row is at the labels
    it squeezes of PyPSA's dimensions (`_lifted`).

    Notes
    -----
    - [writing results](https://energy-models.github.io/datarecord/reference/tools/#writing-results)
    - [lifting rows back](https://energy-models.github.io/datarecord/reference/selecting/#lift)
    """

    #: The record the network was built from, or a selection of it at every snapshot (`_untimed`).
    base: RecordLike
    #: The period `base`'s selection squeezed, at which a single-period network is written.
    period: Any = None

    _LEAVES_OUT_REPEATS: ClassVar[bool] = False

    @cached_property
    def schema(self) -> RecordSchema:
        """The schema of the record `base` selects from: a results layer declares nothing the record does not."""
        return _root(self.base).schema

    @cached_property
    def _shapes(self) -> dict[str, pd.DataFrame]:
        """None: a results layer writes no shape."""
        return {}

    @cached_property
    def _periods(self) -> list[Any]:
        """The investment periods of a multi-period `base` the network solves: its own, else `period`.

        Raises
        ------
        ValueError
            If it carries none and is written at none.
        """
        if len(self.n.investment_periods) > 0:
            return list(self.n.investment_periods)
        if self.period is None:
            msg = (
                "A network written over a multi-period `base` carries investment "
                "periods of it, or is written over the selection at one period "
                "it was built from, `record.select(period=...)`; else set them "
                "with `n.set_investment_periods`"
            )
            raise ValueError(msg)
        return [self.period]

    @cached_property
    def _snapshots(self) -> pd.DataFrame:
        """`n.snapshots` a column per level of `base`'s `snapshot`: over a multi-period `base`, a single-period network's timesteps at its period (`_periods`).

        Raises
        ------
        ValueError
            If `n` is multi-period and `base` is not.
        """
        snapshots = self.n.snapshots
        levels = isinstance(snapshots, pd.MultiIndex)
        if levels and not _multiperiod(self.base):
            msg = "A multi-period network is written over a single-period `base`"
            raise ValueError(msg)
        if levels or not _multiperiod(self.base):
            return snapshots.to_frame(index=False)
        return pd.DataFrame({PERIOD: self._periods[0], TIMESTEP: snapshots})

    def check(self) -> None:
        """Refuse snapshots `_snapshots` refuses, and results over no `scenario`, such as `p_nom_opt`, of a network holding fewer scenarios than the record.

        Such a result is the decision for the scenarios solved alone, which
        would stand beside the other scenarios' results solved jointly. A
        label `base` lacks is refused at the write, where a row names it.

        Raises
        ------
        ValueError
            If the network holds either.
        """
        _ = self._snapshots  # forced, so `_snapshots` refuses at the call
        scenarios = _axis_labels(_root(self.base), SCENARIO)
        held = len(self.n.scenarios) if self.n.has_scenarios else 1
        if len(scenarios) <= held:
            return
        attributes = self.schema.attributes
        first = sorted(a for a in self._restated if SCENARIO not in attributes[a].dims)
        if first:
            msg = (
                f"The network holds {held} of the record's scenarios {scenarios}, "
                f"so its first-stage results {first}, over no `scenario`, would "
                "stand for every scenario: solve every scenario together, or "
                "write a subset solved apart as a collection over a dimension of its own"
            )
            raise ValueError(msg)

    @cached_property
    def _elsewhere(self) -> DuckDBPyRelation | None:
        """`base`'s snapshots the network lacks, at which `base`'s series stand; `None` where it holds them all."""
        rest = _lacking(self.base.dimensions[SNAPSHOT], self._snapshot_rel, SNAPSHOT)
        return rest if rest.limit(1).fetchall() else None

    @cached_property
    def _live_entities(self) -> DuckDBPyRelation | None:
        """The entities active in `_periods` (`_live`), to which a value over no snapshot is written; `None` over a single-period `base`."""
        if not _multiperiod(self.base):
            return None
        names = [
            name
            for c in self.n.components
            if _as_entities(c)
            for name in _live(c, self._periods)
        ]
        frame = pd.DataFrame({ENTITY: pd.Series(names, dtype=object)})
        return cast_declared(self.schema, self.con.from_df(frame))

    @cached_property
    def _holds(self) -> dict[str, DuckDBPyRelation]:
        """The labels the network holds of each dimension a result is over, to which it restates `base`'s results."""
        frames = {
            ENTITY: self._entity_frame[[ENTITY]],
            BUS: self._labels("Bus")[[BUS]],
            GLOBAL_CONSTRAINT: self._labels("GlobalConstraint")[[GLOBAL_CONSTRAINT]],
        }
        if self.n.has_scenarios:
            frames[SCENARIO] = self.n.scenarios.to_frame(index=False)
        labels = {
            d: cast_declared(self.schema, self.con.from_df(f))
            for d, f in frames.items()
        }
        return {**labels, CONNECTION: self._connection_frame.project(col(CONNECTION))}

    @property
    def dimensions(self) -> LazyRelations:
        """The `sub_network` axis: this solve's SubNetworks, as `_restates` says."""
        return LazyRelations(
            self._restates, lambda _: self._sub_network_rel().project(col(SUB_NETWORK))
        )

    @property
    def properties(self) -> LazyRelations:
        """This solve's SubNetworks' properties."""
        return LazyRelations(self._restates, lambda _: self._sub_network_rel())

    @cached_property
    def _restates(self) -> tuple[str, ...]:
        """The axes this layer restates: `sub_network` where the solve or the record has one and it is not left to `base` (`_left_to_base`)."""
        axis = _root(self.base).dimensions.get(SUB_NETWORK)
        held = len(self._sub_networks) > 0 or (
            axis is not None and bool(axis.limit(1).fetchall())
        )
        return (SUB_NETWORK,) if held and not self._left_to_base else ()

    @cached_property
    def _left_to_base(self) -> frozenset[str]:
        """The results this layer leaves to `base`: the `sub_network` axis's, where the record holds a bus or entity the network lacks.

        A selection's SubNetworks are numbered over the selection alone, so
        they name no SubNetwork of the whole network that `base`'s rows at
        the labels it does not hold refer to.
        """
        root = _root(self.base)
        held = {BUS: self._labels("Bus")[BUS], ENTITY: self._entity_frame[ENTITY]}
        if all(set(_axis_labels(root, d)) <= set(labels) for d, labels in held.items()):
            return frozenset()
        return _sub_network_results(self.schema)

    def _sub_network_rel(self) -> DuckDBPyRelation:
        """`_sub_networks` with its columns typed as the schema declares them, not as an empty frame infers them."""
        rel = self.con.from_df(self._sub_networks)
        return cast_declared(self.schema, rel, SUB_NETWORK)

    def _dead_sub_networks(self) -> DuckDBPyRelation | None:
        """The record's SubNetworks this solve does not number, aliased `d`; `None` where it has no axis."""
        axis = _root(self.base).dimensions.get(SUB_NETWORK)
        if axis is None:
            return None
        live = self._sub_network_rel().set_alias("n")
        return (
            axis.set_alias("a")
            .join(live, col("a", SUB_NETWORK) == col("n", SUB_NETWORK), how="anti")
            .set_alias("d")
        )

    @property
    def attributes(self) -> LazyRelations:
        """Every result with rows, `base`'s included."""
        results = self._restated
        return LazyRelations(tuple(results), results.__getitem__)

    @cached_property
    def _restated(self) -> dict[str, DuckDBPyRelation]:
        """This solve's results but those `_left_to_base`, then each row of `base`'s at labels it holds (`_holds`) it leaves out as NULL, but those of a SubNetwork it drops, and `base`'s series settled at `_elsewhere`.

        A value over no snapshot is kept to `_live_entities` on both sides,
        and every row is at the labels `base` squeezes (`_lifted`).
        """
        kept = self._left_to_base
        written = {
            a: self._live_only(a, self._lifted(a, r))
            for a, r in self._result_rels.items()
            if a not in kept
        }
        outputs = _registry().schema.attributes.keys() - _registry().inputs - kept
        dead = self._dead_sub_networks()
        restated = dict(written)
        for attr in sorted(outputs & set(self.base.attributes)):
            columns = self.schema.long_columns_for(attr)
            matched = [c for c in columns if c != "value"]
            rows = self._live_only(attr, self._base_rows(attr))
            for dim in self._holds.keys() & set(matched):
                rows = _null_or_in(rows, col(dim), self._holds[dim], dim)
            parts = [written[attr]] if attr in written else []
            elsewhere = self._elsewhere
            if SNAPSHOT in matched and elsewhere is not None:
                over = frozenset({SNAPSHOT})
                parts.append(settle(rows, {SNAPSHOT: elsewhere}, Flags(over, over)))
                rows = rows.set_alias("r").join(
                    elsewhere.set_alias("e"),
                    col("r", SNAPSHOT) == col("e", SNAPSHOT),
                    how="anti",
                )
            stale = _stale(rows, written.get(attr), matched)
            if dead is not None and SUB_NETWORK in matched:
                stale = stale.set_alias("s").join(
                    dead, col("s", SUB_NETWORK) == col("d", SUB_NETWORK), how="anti"
                )
            null = lit(None).cast(self.schema.duck_type(self.schema.attributes[attr]))
            parts.append(
                stale.project(
                    *(null.alias(c) if c == "value" else col(c) for c in columns)
                )
            )
            restated[attr] = reduce(DuckDBPyRelation.union, parts)
        return restated

    def _lifted(self, attr: str, rows: DuckDBPyRelation) -> DuckDBPyRelation:
        """The network's `rows` of `attr` at the labels `base` squeezes of PyPSA's dimensions, such as `scenario`, rather than NULL there.

        A dimension of the record's own stays NULL (`_as_declared`), as a member's
        rows are, which `_StackedSource.of` labels where they differ.
        """
        if not isinstance(self.base, Selection):
            return rows
        columns = self.base.schema.long_columns_for(attr)
        lifted = self.base.lift(attr, rows.select(*map(col, columns)))
        return lifted.select(
            *self._as_declared(attr, self.schema.long_columns_for(attr))
        )

    def _base_rows(self, attr: str) -> DuckDBPyRelation:
        """`base`'s rows of `attr`, as `_lifted` puts the network's."""
        rows = self.base.attributes[attr]
        if isinstance(self.base, Selection):
            rows = self.base.lift(attr, rows)
        return rows.select(*self._as_declared(attr, self.schema.long_columns_for(attr)))

    def _live_only(self, attr: str, rows: DuckDBPyRelation) -> DuckDBPyRelation:
        """`rows` of `attr`, a value over no snapshot only at `_live_entities` or NULL on `entity`."""
        live = self._live_entities
        if live is None or SNAPSHOT in rows.columns:
            return rows
        if ENTITY in rows.columns:
            on = col(ENTITY)
        elif CONNECTION in rows.columns:
            on = fn.struct_extract(col(CONNECTION), lit(ENTITY))
        else:
            return rows
        return _null_or_in(rows, on, live, ENTITY)


def _null_or_in(
    rows: DuckDBPyRelation, on: Expression, among: DuckDBPyRelation, key: str
) -> DuckDBPyRelation:
    """The `rows` whose `on` is NULL or among the values of `among`'s `key`, as SQL's `IN` keeps them."""
    listed = among.project(col(key).alias("_among")).distinct()
    joined = rows.join(listed, on == col("_among"), how="left")
    return joined.filter(on.isnull() | col("_among").isnotnull()).project(
        star(exclude=["_among"])
    )


def _stale(
    rows: DuckDBPyRelation, written: DuckDBPyRelation | None, columns: Sequence[str]
) -> DuckDBPyRelation:
    """The distinct `columns` of `rows` that `written` does not write again.

    A row is written again where a row of `written` covers it (`uncovered`),
    as a row NULL on `scenario` covers `base`'s at every scenario. A row
    over no snapshot is stale where no row over no snapshot covers it. A row
    at a snapshot is stale where none covers it but on `snapshot`: a melted
    series writes every snapshot of each coordinate it holds, so the rows are
    matched once per series, not once per snapshot.

    Notes
    -----
    - [the broadcast rule](https://energy-models.github.io/datarecord/reference/data-model/#the-broadcast-rule)
    """
    if written is None:
        return rows.select(*map(col, columns)).distinct()
    if SNAPSHOT not in columns:
        return uncovered(rows.select(*map(col, columns)).distinct(), written, columns)
    whole = [c for c in columns if c != SNAPSHOT]
    over_none = col(SNAPSHOT).isnull()
    held = rows.select(*map(col, whole), over_none.alias("_over_none")).distinct()
    statics = written.filter(over_none).select(*map(col, whole)).distinct()
    series = written.select(*map(col, whole)).distinct()
    stale = uncovered(held.filter(col("_over_none")), statics, whole).union(
        uncovered(held.filter(~col("_over_none")), series, whole)
    )
    on = null_safe("r", "s", whole) & (
        col("r", SNAPSHOT).isnull() == col("s", "_over_none")
    )
    return (
        rows.set_alias("r")
        .join(stale.set_alias("s"), on, how="semi")
        .select(*map(col, columns))
        .distinct()
    )


def _sub_network_results(schema: RecordSchema) -> frozenset[str]:
    """The results naming a SubNetwork: a line's `sub_network` and every attribute over the `sub_network` axis."""
    return frozenset(
        name
        for name, spec in schema.attributes.items()
        if name == SUB_NETWORK or SUB_NETWORK in spec.dims
    )


def _lacking(
    rel: DuckDBPyRelation, other: DuckDBPyRelation, dim: str
) -> DuckDBPyRelation:
    """The rows of `rel` whose label of `dim` `other` lacks."""
    return rel.set_alias("a").join(
        other.set_alias("b"), col("a", dim) == col("b", dim), how="anti"
    )


def _held(relations: Mapping[Any, Relations], key: str) -> dict[Any, DuckDBPyRelation]:
    """`key`'s relation in each member's `relations` that holds it."""
    return {label: rels[key] for label, rels in relations.items() if key in rels}


def _keys(relations: Mapping[Any, Relations]) -> tuple[str, ...]:
    """Every member's keys of `relations`, in the order first held."""
    return tuple(dict.fromkeys(k for rels in relations.values() for k in rels))


def _differs(held: Mapping[Any, DuckDBPyRelation], labels: Sequence[Any]) -> bool:
    """Whether an attribute's rows, `held` by each member holding it, differ across the members' `labels`.

    Each member is stacked with the first in DuckDB, stopping at the first
    that differs: where a row is held by one alone, or its values clash
    (`_clash`). A missing key is a label like any other.
    """
    if any(label not in held for label in labels):
        return True
    first, *rest = held.values()
    matched = [col(c) for c in first.columns if c != "value"]

    def apart(other: DuckDBPyRelation) -> bool:
        stacked = first.union(other.select(*map(col, first.columns)))
        clash = ((fn.count() < lit(2)) | _clash(stacked)).alias("clash")
        clashing = stacked.group_by(*matched).agg(clash).filter(col("clash"))
        return bool(clashing.limit(1).fetchall())

    return any(apart(other) for other in rest)


def _widened(
    schema: RecordSchema, dim: str, labels: Sequence[Any], differing: Container[str]
) -> RecordSchema:
    """`schema` with each of `differing` over `dim`, and `dim`, if new, declared from `labels` and `partial`."""
    attributes = {
        name: spec.model_copy(update={"dims": spec.dims | {dim}})
        if name in differing
        else spec
        for name, spec in schema.attributes.items()
    }
    dimensions = dict(schema.dimensions)
    partial = schema.partial or frozenset()
    if dim not in dimensions:
        added = Dimension(dtype=_column_dtype(pd.Series(labels)))
        dimensions = {dim: added, **dimensions}
        partial = partial | {dim}
    return _rebuilt(
        schema, dimensions=dimensions, attributes=attributes, partial=partial
    )


def _axis_union(
    schema: RecordSchema,
    subject: str,
    held: Mapping[Any, DuckDBPyRelation],
    by: str,
    con: DuckDBPyConnection,
) -> DuckDBPyRelation:
    """The members' `held` relations of one axis or its properties as one, typed as declared.

    Its labels are in one order (`_ordered_union`), each column's values agreed (`_agreed`).
    """
    fields = list(schema.over(subject)) or [subject]
    frames = {
        label: unpacked(schema, subject, rel).df().set_index(fields)
        for label, rel in held.items()
    }
    order = _ordered_union(subject, {label: f.index for label, f in frames.items()}, by)
    columns = next(iter(frames.values())).columns
    agreed = {
        c: _agreed(subject, c, {label: f[c] for label, f in frames.items()}, by, con)
        for c in columns
    }
    frame = pd.DataFrame(agreed, index=order, columns=columns)
    rel = con.from_df(frame.reset_index(names=fields))
    if subject in schema.multi_dimensions:
        struct = packed(schema, subject, fields, {}).alias(subject)
        rel = rel.project(struct, *map(col, columns))
    return cast_declared(schema, rel, subject)


def _labelled(
    schema: RecordSchema, attr: str, held: Mapping[Any, DuckDBPyRelation], dim: str
) -> DuckDBPyRelation:
    """Each member's rows of `attr`, an attribute over `dim`, at its label."""
    columns = schema.long_columns_for(attr)
    label_type = schema.duck_type(schema.dimensions[dim])

    def at(label: Any, rel: DuckDBPyRelation) -> DuckDBPyRelation:
        labelled = lit(label).cast(label_type).alias(dim)
        rows = rel.select(*(labelled if c == dim else col(c) for c in columns))
        return cast_declared(schema, rows, attribute=attr)

    return reduce(DuckDBPyRelation.union, (at(*item) for item in held.items()))


@dataclass(frozen=True)
class _StackedSource:
    """A `NetworkCollection`'s members, each presented on its own, as one record along a dimension (`of`).

    Notes
    -----
    - [a collection](https://energy-models.github.io/datarecord/reference/tools/#a-collection)
    """

    schema: RecordSchema
    dimensions: Relations
    properties: Relations
    attributes: Relations
    con: DuckDBPyConnection

    @classmethod
    def of(
        cls,
        members: Mapping[Any, _NetworkSource],
        dim: str,
        con: DuckDBPyConnection,
        base: RecordLike | None,
    ) -> _StackedSource:
        """`members`, each source by its label of `dim`, as one record over `base`, checked whole.

        Their axes and properties are one union (`_axis_union`), checked
        before any attribute. An attribute whose rows differ across the
        members (`_differs`) is over `dim`, each member's rows at its
        label; any other is held once. Over a `base` holding labels of `dim`
        the members lack, every attribute is at each member's label, the
        `dim` axis and the results naming a SubNetwork
        (`_sub_network_results`) left to `base`, since the members number
        their SubNetworks over themselves alone.

        Raises
        ------
        ValueError
            If two members declare different dimensions, properties or attributes,
            or carry custom columns on different types, `dim` is one their
            shapes make, a member's label is one `base`'s axis of `dim`
            lacks, they order the labels they share otherwise
            (`_ordered_union`), or hold different properties for one label
            (`_agreed`).
        """
        (first, schema), *rest = ((label, m.schema) for label, m in members.items())

        def declared(of: RecordSchema) -> tuple:
            return of.dimensions, of.properties, of.attributes, of.meta.get(_CUSTOM)

        for label, other in rest:
            if declared(other) != declared(schema):
                msg = (
                    f"The network of {dim} {label!r} declares other dimensions, "
                    f"properties, attributes or custom columns per type than "
                    f"that of {dim} {first!r}"
                )
                raise ValueError(msg)
        if _shape_properties(schema, dim):
            msg = (
                f"A collection's index names {dim!r}, a dimension the members' shapes "
                "make: it is `period` or a dimension of its own"
            )
            raise ValueError(msg)
        labels = list(members)
        whole = [] if base is None else _axis_labels(_root(base), dim)
        lacking = [label for label in labels if whole and label not in whole]
        if lacking:
            msg = f"The collection has {dim} labels `base` lacks: {lacking}"
            raise ValueError(msg)
        apart = len(labels) < len(whole)
        left = _sub_network_results(schema) if apart else frozenset()
        held_dims = {label: m.dimensions for label, m in members.items()}
        dims = {
            d: _axis_union(schema, d, _held(held_dims, d), dim, con)
            for d in _keys(held_dims)
            if d != dim and d not in left
        }
        held_properties = {label: m.properties for label, m in members.items()}
        properties = {
            s: _axis_union(schema, s, _held(held_properties, s), dim, con)
            for s in _keys(held_properties)
            if s not in left
        }
        attributes = {label: m.attributes for label, m in members.items()}
        names = [a for a in _keys(attributes) if a not in left]
        held = {a: _held(attributes, a) for a in names}
        if apart:
            differing = set(names)
        else:
            differing = {a for a in names if _differs(held[a], labels)}
        schema = _widened(schema, dim, labels, differing)
        if not apart:
            axis = con.from_df(pd.DataFrame({dim: labels}))
            dims[dim] = cast_declared(schema, axis, dim)
        rows = {
            attr: _labelled(schema, attr, held[attr], dim)
            if attr in differing
            else next(iter(held[attr].values()))
            for attr in names
        }
        return cls(schema, dims, properties, rows, con)

    def flags(self, **categories: str | Sequence[str]) -> dict[str, Flags]:
        """The flags of these rows read as one layer, as a record written from them answers.

        Notes
        -----
        - [Flags](https://energy-models.github.io/datarecord/reference/record/#flags)
        """
        return self._fold.flags(**categories)

    @cached_property
    def _fold(self) -> Fold:
        return Fold.as_one_layer(self)


@cache
def _known_types() -> frozenset[str]:
    """The component types PyPSA's type registry knows."""
    from pypsa.components.types import all_components

    return frozenset(c.name for c in all_components.values())


def _required_attributes(ctype: str) -> frozenset[str]:
    """`ctype`'s mandatory input attributes, from PyPSA's registry, but `name`, which the member list supplies."""
    from pypsa.components.types import get as get_component_type

    defaults = get_component_type(ctype).defaults
    required = defaults.index[defaults["status"].astype(str) == "Input (required)"]
    return frozenset(required) - {"name"}


def _record_connections(record: RecordLike) -> pd.DataFrame | None:
    """Every type's connections as flat `(entity, port, bus)` rows, read once for `_TypeMembers.of` to scope per type."""
    frame = record.properties.get(CONNECTION)
    if frame is None:
        return None
    return unpacked(record.schema, CONNECTION, frame).df()


def _tuples_of(tuples: DuckDBPyRelation, members: DuckDBPyRelation) -> DuckDBPyRelation:
    """The `connection` tuples of `tuples` whose entity is one of `members`."""
    return tuples.set_alias("t").join(
        members.project(col(ENTITY)).set_alias("m"),
        fn.struct_extract(col("t", CONNECTION), lit(ENTITY)) == col("m", ENTITY),
        how="semi",
    )


@dataclass(frozen=True)
class _TypeMembers:
    """One type's members and their connections, read once for `verify` and `build` to share."""

    #: `_members`: the static frame PyPSA's `n.<type>` starts from.
    members: DuckDBPyRelation | None
    #: The members' entity labels.
    entities: frozenset[str]
    #: The members' connections, each at its port; `None` where they have none.
    connections: pd.DataFrame | None
    #: The attributes with a row reaching a member, as `flags` of the type names them.
    reached: frozenset[str]

    @classmethod
    def of(
        cls,
        record: RecordLike,
        ctype: str,
        connections: pd.DataFrame | None,
        reached: Iterable[str],
    ) -> _TypeMembers:
        """`ctype`'s reads, scoping `connections` (`_record_connections`) to it."""
        members = _members(record, ctype)
        entities = frozenset(
            ()
            if members is None
            else (entity for (entity,) in members.project(col(ENTITY)).fetchall())
        )
        mine = None
        if connections is not None:
            mine = connections[connections[ENTITY].isin(entities)]
        return cls(
            members,
            entities,
            None if mine is None or mine.empty else mine,
            frozenset(reached),
        )

    @property
    def columns(self) -> frozenset[str]:
        """The properties the members carry, defaults applied."""
        return (
            frozenset(self.members.columns) if self.members is not None else frozenset()
        )

    def port_attributes(self, ctype: str) -> frozenset[str]:
        """The `bus0`/`bus1`/... columns the connections supply for every member, not an entity left attached to no bus.

        Notes
        -----
        - [ports](https://energy-models.github.io/datarecord/reference/tools/#ports)
        - [deletion](https://energy-models.github.io/datarecord/reference/layers/#removing-labels)
        """
        if self.connections is None:
            return frozenset()
        table = _port_table(ctype)
        return frozenset(
            table.column(BUS, port)
            for port, rows in self.connections.groupby(PORT)
            if self.entities <= set(rows[ENTITY])
        )


def _collapse_connections(
    static: DuckDBPyRelation,
    connections: pd.DataFrame | None,
    ctype: str,
    con: DuckDBPyConnection,
) -> DuckDBPyRelation:
    """Add `bus0`/`bus1`/... and per-port input columns to a static frame from its connection rows.

    Parameters
    ----------
    connections
        `ctype`'s connections (`_TypeMembers.connections`).

    Notes
    -----
    - [ports](https://energy-models.github.io/datarecord/reference/tools/#ports)
    """
    if connections is None:
        return static
    table = _port_table(ctype)
    stems = [BUS, *(s for s in sorted(_per_port_stems() - {BUS}) if s in connections)]
    pieces = []
    for stem in stems:
        piece = connections.pivot(index=ENTITY, columns=PORT, values=stem)
        piece = piece[[p for p in piece if table.carries(stem, p)]]
        piece.columns = [table.column(stem, port) for port in piece]
        pieces.append(piece if stem == BUS else piece.dropna(axis=1, how="all"))
    _dr_wide = pd.concat(pieces, axis=1).reset_index()
    ports = con.sql("FROM _dr_wide").set_alias("ports")
    joined = static.set_alias("s").join(
        ports, col("s", ENTITY) == col("ports", ENTITY), how="left"
    )
    return joined.project(
        *(col("s", c) for c in static.columns),
        *(col("ports", c) for c in ports.columns if c != ENTITY),
    )


def _port_columns(
    long: DuckDBPyRelation,
    stem: str,
    connections: pd.DataFrame | None,
    ctype: str,
    con: DuckDBPyConnection,
) -> dict[str, tuple[int, DuckDBPyRelation]]:
    """A per-connection attribute's rows split into PyPSA's port columns that carry `stem`, each with its port.

    A row naming no connection of `connections` is dropped.

    Parameters
    ----------
    long
        The attribute's rows, carrying `entity` and `port`.
    connections
        `ctype`'s connections (`_TypeMembers.connections`).

    Notes
    -----
    - [ports](https://energy-models.github.io/datarecord/reference/tools/#ports)
    """
    if connections is None:
        return {}
    _dr_keyed = connections[[ENTITY, PORT]]
    keyed = con.sql("FROM _dr_keyed").set_alias("ports")
    placed = long.set_alias("v").join(
        keyed,
        ex_all(col("v", c) == col("ports", c) for c in (ENTITY, PORT)),
        how="semi",
    )
    table = _port_table(ctype)
    columns = {
        table.column(stem, port): port
        for port in connections[PORT].unique().tolist()
        if table.carries(stem, port)
    }
    return {
        column: (
            port,
            placed.filter(col(PORT) == lit(port))
            .project(star(exclude=[PORT]))
            .set_alias(column),
        )
        for column, port in columns.items()
    }


def _components(record: RecordLike) -> list[str]:
    """The `ctype` labels `record`'s entity axis has members of, sorted."""
    frame = record.properties.get(ENTITY)
    if frame is None or CTYPE not in frame.columns:
        return []
    labels = frame.project(col(CTYPE)).distinct().fetchall()
    return sorted(str(label) for (label,) in labels if label is not None)


def _members(record: RecordLike, ctype: str) -> DuckDBPyRelation | None:
    """`ctype`'s members in axis order, with the properties it takes (`_taken`), defaults applied, `ctype` left out.

    `None` where the record has no `ctype` property on its entity axis.

    Notes
    -----
    - [where a value lives](https://energy-models.github.io/datarecord/reference/format/#where-a-value-lives)
    - [axis order](https://energy-models.github.io/datarecord/reference/data-model/#dimensions-and-labels)
    """
    schema = record.schema
    if CTYPE not in schema.categorizing(ENTITY):
        return None
    rel = matching(record.properties[ENTITY], {CTYPE: (ctype,)})
    outlines = _shape_properties(schema, ENTITY)
    held = [name for name in schema.properties[ENTITY] if name not in outlines]
    names = _taken(schema, ctype, held)
    defaulted = with_defaults(schema, ENTITY, rel, names, record.con)
    return _empty_for_none(defaulted.project(star(exclude=[CTYPE])))


#: The tool, a module-level singleton.
class PyPSACollectionTool(Tool):
    """Build a `pypsa.NetworkCollection` from a record and read its results back, each member through `network`.

    The collection is over the record's dimension of its own, one network per
    label, or, of a multi-period record without one, over `period`: a myopic
    run, one network per investment period.

    Notes
    -----
    - [a collection](https://energy-models.github.io/datarecord/reference/tools/#a-collection)
    """

    name = "pypsa-collection"

    def __init__(self, network: PyPSATool) -> None:
        self.network = network
        self.schema = network.schema

    def requires(self, record: RecordLike) -> Requirements:
        """What `network` requires of each member (`PyPSATool.requires`)."""
        return self.network.requires(record)

    def verify(self, record: RecordLike) -> Requirements:
        """What the record fails to supply for any member's build (`PyPSATool.verify`), each member narrowed on its own; falsy if it is usable.

        Reports each dimension of its own of a record declaring more than one in
        `unsupported_dimensions`, and nothing else then.

        Raises
        ------
        ValueError
            If the record has no dimension of its own and is not multi-period, or
            as `PyPSATool.verify` raises for a member.

        Notes
        -----
        - [a collection](https://energy-models.github.io/datarecord/reference/tools/#a-collection)
        """
        if refused := _nested(record):
            return refused
        _, members = _collected(record)
        reports = (self.network.verify(m) for m in members.values())
        return reduce(operator.or_, reports, Requirements())

    def build(self, record: RecordLike) -> pypsa.NetworkCollection:
        """The collection of the networks of each label of the record's dimension of its own, else of each period, indexed by it in axis order.

        A member is `network`'s build of `record.select(dim=label)`, or of
        `record.select(period=[p])`: the multi-period network of one period,
        holding the entities active in it.

        Raises
        ------
        ValueError
            As `verify` and `PyPSATool.build` raise.
        UnsupportedRecordError
            If the record has more than one dimension of its own, or a member's
            build reports anything missing.

        Notes
        -----
        - [a collection](https://energy-models.github.io/datarecord/reference/tools/#a-collection)
        - [selecting before a build](https://energy-models.github.io/datarecord/reference/tools/#selecting-before-a-build)
        """
        import pypsa

        with self.plans(record) as plans:
            networks = [plan.network() for plan in plans]
            return pypsa.NetworkCollection(pd.Series(networks, index=plans.index))

    @contextmanager
    def plans(self, record: RecordLike) -> Iterator[pd.Series]:
        """The plan of each network `build` builds (`PyPSATool.plan`), indexed as the collection, for the `with` block.

        Leaving the block closes every plan, and the variants made from each.

        Raises
        ------
        ValueError
            As `verify` and `PyPSATool.plan` raise.
        UnsupportedRecordError
            If the record has more than one dimension of its own, or a member's
            plan reports anything missing.

        Notes
        -----
        - [a collection](https://energy-models.github.io/datarecord/reference/tools/#a-collection)
        - [planning a build](https://energy-models.github.io/datarecord/reference/tools/#planning-a-build)
        """
        if refused := _nested(record):
            raise UnsupportedRecordError(self.name, refused)
        dim, members = _collected(record)
        with ExitStack() as tables:
            plans = [
                tables.enter_context(self.network.plan(m)) for m in members.values()
            ]
            yield pd.Series(
                plans, index=pd.Index(list(members), name=dim), dtype=object
            )

    def to_datarecord(
        self,
        model: pypsa.NetworkCollection,
        con: DuckDBPyConnection,
        *,
        results_only: bool = False,
        base: RecordLike | None = None,
    ) -> RecordLike:
        """Present a `NetworkCollection` as the one `Record` `write_layer` persists, checked whole before this returns.

        The collection is over the dimension its one index level names. Over
        `period` it is a myopic run, written as the one multi-period network
        holding every member's period. Over any other name, a dimension of the
        record's own, each member is written as `network` writes it, over
        `base` at its label where `base` holds the dimension: an attribute whose
        values differ across the members is over the dimension, one they agree on
        written once. Over a `base` holding labels of the dimension the collection
        lacks, every result is at each member's label, and the dimension's axis and
        the SubNetworks are left to `base`.

        Raises
        ------
        ValueError
            If `base` is missing with `results_only`, or given without it. If
            the collection has more than one index level, its dimension is one the
            PyPSA schema declares but `period` (`scenario` included) or one
            its shapes make, or `base` has a dimension of its own other than it.
            If a `period` member is stochastic or holds another investment
            period than its label, or two hold different static values for
            one entity active in both. If members differ where they must
            agree: snapshots, components, schemas, custom columns per type,
            axis order or properties. If a label is one `base`'s axis of the
            dimension lacks, or as `PyPSATool.to_datarecord` refuses a member.
        UnsupportedRecordError
            If two component types share a name.

        Notes
        -----
        - [a collection](https://energy-models.github.io/datarecord/reference/tools/#a-collection)
        - [writing results](https://energy-models.github.io/datarecord/reference/tools/#writing-results)
        """
        _require_base(results_only, base)
        if base is not None and not results_only:
            msg = (
                "A `NetworkCollection` is exported whole over nothing: it takes "
                "`base` with `results_only=True` only"
            )
            raise ValueError(msg)
        members = _collection_members(model, base)
        dim = model.index.name
        if dim == PERIOD:
            merged = _over_periods(members, results_only, con)
            return self.network.to_datarecord(
                merged, con, results_only=results_only, base=base
            )
        _alike(members, dim)
        sources = {
            label: self.network._source(
                m, con, _member_base(base, dim, label), results_only
            )
            for label, m in members.items()
        }
        return _StackedSource.of(sources, dim, con, base)


def _nested(record: RecordLike) -> Requirements:
    """The record's dimensions of its own where it declares more than one, which no collection is over; empty otherwise."""
    own = _own_dims(record.schema)
    return Requirements(unsupported_dimensions=frozenset(own if len(own) > 1 else ()))


def _collected(record: RecordLike) -> tuple[str, dict[Any, Selection]]:
    """The dimension a collection of `record` is over, and each member's selection by its label.

    The record's one dimension of its own, each member at one label of it, else
    `period`, each member at a list of one period, so it builds a
    multi-period network of that period as a myopic run holds it.

    Raises
    ------
    ValueError
        If the record has no dimension of its own and is not multi-period.
    """
    own = _own_dims(record.schema)
    if not own and not _multiperiod(record):
        msg = (
            "A collection is built from a record with a dimension of its own, one "
            "network per label, or a multi-period one, one network per period"
        )
        raise ValueError(msg)
    dim = own[0] if own else PERIOD
    members = {
        label: select(record, **{dim: label if own else [label]})
        for label in _axis_labels(record, dim)
    }
    return dim, members


PyPSA = PyPSATool()
PyPSACollection = PyPSACollectionTool(PyPSA)
