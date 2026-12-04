# SPDX-FileCopyrightText: datarecord contributors
#
# SPDX-License-Identifier: MIT

"""A record as a mathspec fragment, and its data as the tables a mathspec engine reads.

`fragment` declares what a record's schema holds, so a spec that lists the
names it reads under `given:` and is merged with it (`mathspec.merge`) is
checked against the record before any data moves. `tables` reads the data of
the merged program off the record, by the same names.

A dimension keeps its name, and a multi-dimension is a dimension with members.
A property that refers to a dimension is the relation `<subject>_<name>`, any
other property the parameter `<subject>_<name>`. An attribute is a parameter
of its own name, its `missing:` the schema's `default`. An attribute that may
carry a curve also declares `<name>_breakpoint` (the abscissae) and
`<name>_curve` (the ordinates) over its dimensions and `breakpoint`, the
position of a corner in its curve.

`widened` goes the other way: a record whose schema also declares what a
program adds, so a run's results are set back into it under their own names.

Notes
-----
- [the schema](https://energy-models.github.io/datarecord/reference/schema/)
- [the broadcast rule](https://energy-models.github.io/datarecord/reference/data-model/#the-broadcast-rule)
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from duckdb import ColumnExpression as col
from duckdb import ConstantExpression as lit
from duckdb import row_number, sqltypes

from datarecord.duck import ex_all, values_relation
from datarecord.protocols import Flags, Relations
from datarecord.schema.schema import Schema
from datarecord.schema.specs import AttributeSpec, Dimension, PropertySpec
from datarecord.settle import settle

if TYPE_CHECKING:
    from collections.abc import Collection, Iterator

    import pyarrow as pa
    from duckdb import DuckDBPyRelation, Expression
    from mathspec.program import Program

    from datarecord.protocols import RecordLike

BREAKPOINT = "breakpoint"


@dataclass(frozen=True)
class _Entry:
    """One relation or parameter a schema declares: where its rows live, and how it reads."""

    dims: tuple[str, ...]
    spec: AttributeSpec | PropertySpec
    source: str
    subject: str | None = None
    values: str | None = None
    curve: str | None = None


def fragment(schema: Schema, names: Collection[str] | None = None) -> dict[str, Any]:
    """The mathspec fragment declaring the dimensions, relations and parameters of a record of `schema`.

    Parameters
    ----------
    names
        The relations and parameters to declare, all where None. A name
        `schema` does not declare is skipped, so `mathspec.merge` leaves it
        under `given:`. Every dimension is declared.

    Raises
    ------
    ValueError
        Where a member of a multi-dimension is named apart from the dimension
        it draws on, or two entries declared take one name, or a dimension's.
    """
    kept = _entries(schema, names)
    dimensions = {n: _dimension(schema, n, d) for n, d in schema.dimensions.items()}
    if any(e.curve for e in kept.values()):
        dimensions[BREAKPOINT] = {"dtype": "int", "ordered": True}
    relations = {
        n: {"key": e.dims[0], "values": e.values, "missing": "absent"}
        for n, e in kept.items()
        if e.values is not None
    }
    parameters = {
        n: {"dims": list(e.dims), "dtype": e.spec.dtype, "missing": _missing(e)}
        for n, e in kept.items()
        if e.values is None
    }
    return {"dimensions": dimensions, "relations": relations, "parameters": parameters}


def tables(record: RecordLike, program: Program) -> dict[str, pa.Table]:
    """The tables `program` reads off `record`, as Arrow tables keyed by name.

    A dimension is one column of its labels, a multi-dimension one column per
    member. A parameter's rows are the record's, settled by the broadcast
    rule, and a row where the schema's default differs from its `missing:`,
    such as a `default_by` category. A curve's rows are its own parameters'.
    A name `program` declares and the record holds no data for is left out.

    Raises
    ------
    ValueError
        Where a default differs by the categories of two dimensions, or two
        entries read take one name.
    """
    schema = record.schema
    read = {*program.relations, *program.parameters} - set(program.dimensions)
    entries = _entries(schema, read)
    flags = record.flags()
    out: dict[str, pa.Table] = {}
    for name in program.dimensions:
        if name in schema.dimensions:
            out[name] = _labels(record, name).to_arrow_table()
    if BREAKPOINT in program.dimensions:
        out[BREAKPOINT] = _positions(record, entries, program).to_arrow_table()
    for name in (*program.relations, *program.parameters):
        if name in entries:
            table = _table(record, name, entries[name], program, flags)
            out[name] = table.to_arrow_table()
    return out


def widened(record: RecordLike, program: Program) -> RecordLike:
    """`record`, its schema also declaring what `program` adds, ready for `Workspace.write`.

    A dimension `program` declares and the schema lacks is added, with its
    members where it has them. A relation `<key>_<value>` between two
    dimensions that are no multi-dimensions is the property `key.value`. Each
    variable and constraint is a float attribute over its dims, for its
    solution and its dual, replacing an attribute of that name that holds no
    rows.

    Raises
    ------
    ValueError
        Where a result would replace an attribute that holds rows.

    Notes
    -----
    - [compatibility](https://energy-models.github.io/datarecord/reference/schema/#compatibility)
    """
    schema = record.schema
    results = {**program.variables, **program.constraints}
    replaced = sorted(results.keys() & schema.attributes.keys())
    stored = record.attributes
    held = [n for n in replaced if n in stored and stored[n].limit(1).fetchall()]
    if held:
        msg = f"the record holds rows of {held}, which results of the same name would replace"
        raise ValueError(msg)
    dimensions = dict(schema.dimensions)
    for name, dim in program.dimensions.items():
        if name not in dimensions:
            dimensions[name] = (
                Dimension(over={m: m for m in dim.over})
                if dim.over
                else Dimension(dtype=dim.dtype)
            )
    properties = {subject: dict(specs) for subject, specs in schema.properties.items()}
    for name, relation in program.relations.items():
        pair = _pair(name, relation.key, relation.values, dimensions)
        if pair is not None and pair[1] not in properties.get(pair[0], {}):
            properties.setdefault(pair[0], {})[pair[1]] = PropertySpec(one_of=pair[1])
    attributes = {n: a for n, a in schema.attributes.items() if n not in replaced}
    for name, entry in results.items():
        attributes[name] = AttributeSpec(dtype="float", dims=frozenset(entry.dims))
    wider = Schema(
        **{
            **schema.model_dump(),
            "dimensions": dimensions,
            "properties": properties,
            "attributes": attributes,
        }
    )
    return _Widened(record, wider, frozenset(replaced))


def _pair(
    name: str,
    key: tuple[str, ...],
    values: tuple[str, ...],
    dimensions: dict[str, Dimension],
) -> tuple[str, str] | None:
    """The subject and property relation `name` is held as, None where a record cannot hold it."""
    if len(key) != 1 or len(values) != 1 or name != f"{key[0]}_{values[0]}":
        return None
    if any(dimensions[d].over for d in (*key, *values)):
        return None
    return key[0], values[0]


@dataclass(frozen=True)
class _Widened:
    """A `RecordLike` read as its `record`, under the wider `schema`, without the attributes `replaced`."""

    record: RecordLike
    schema: Schema
    replaced: frozenset[str]

    @property
    def con(self) -> Any:
        return self.record.con

    @property
    def dimensions(self) -> Relations:
        return self.record.dimensions

    @property
    def properties(self) -> Relations:
        return self.record.properties

    @property
    def attributes(self) -> Relations:
        held = self.record.attributes
        return {n: held[n] for n in held if n not in self.replaced}

    def flags(self, **categories: Any) -> dict[str, Flags]:
        return self.record.flags(**categories)


def _entries(schema: Schema, names: Collection[str] | None) -> dict[str, _Entry]:
    """The relations and parameters `schema` declares among `names`, by the name a spec reads each under."""
    out: dict[str, _Entry] = {}
    for name, entry in _listed(schema):
        if names is not None and name not in names:
            continue
        if name in out or name in schema.dimensions:
            msg = (
                f"the record declares two entries a spec reads as {name!r}; rename one"
            )
            raise ValueError(msg)
        out[name] = entry
    return out


def _listed(schema: Schema) -> Iterator[tuple[str, _Entry]]:
    for subject, specs in schema.properties.items():
        for prop, spec in specs.items():
            entry = _Entry((subject,), spec, prop, subject, values=spec.one_of)
            yield f"{subject}_{prop}", entry
    for attr, attribute in schema.attributes.items():
        dims = schema.dimensions_of(attr)
        yield attr, _Entry(dims, attribute, attr)
        if attribute.breakpoints:
            point = AttributeSpec(dtype="float", dims=frozenset(dims))
            curved = (*dims, BREAKPOINT)
            yield f"{attr}_breakpoint", _Entry(curved, point, attr, curve=BREAKPOINT)
            yield f"{attr}_curve", _Entry(curved, attribute, attr, curve="value")


def _dimension(schema: Schema, name: str, dim: Dimension) -> dict[str, Any]:
    """The mathspec declaration of dimension `name`."""
    if dim.over is None:
        declared: dict[str, Any] = {"dtype": dim.dtype}
        if dim.one_of is not None:
            declared["one_of"] = list(dim.one_of)
        return declared | _described(dim)
    renamed = {f: d for f, d in schema.over(name).items() if f != d}
    if renamed:
        msg = (
            f"the multi-dimension {name!r} names members apart from the dimensions they "
            f"draw on, {renamed}, and a mathspec member is named for its dimension"
        )
        raise ValueError(msg)
    return {"over": list(dim.over)} | _described(dim)


def _described(spec: Dimension | AttributeSpec | PropertySpec) -> dict[str, str]:
    return {} if spec.description is None else {"description": spec.description}


def _missing(entry: _Entry) -> Any:
    """What a spec reads where `entry` has no row: the schema's default, or `absent` where mathspec cannot state it."""
    default = None if entry.curve else entry.spec.default
    if isinstance(default, bool | int | float) and not (
        isinstance(default, float) and math.isnan(default)
    ):
        return default
    return "absent"


def _labels(record: RecordLike, dim: str) -> DuckDBPyRelation:
    """The labels of `dim`, a multi-dimension's as one column per member."""
    return record.dimensions[dim].project(*_flat(record.schema, dim))


def _flat(schema: Schema, dim: str) -> list[Expression]:
    """`dim` as the columns a spec reads it under: its labels, or one column per member, an enum as text."""
    column = col(dim)
    over = schema.over(dim)
    if over:
        return [column[f].alias(f) for f in over]
    if schema.dimensions[dim].one_of is not None:
        return [column.cast(sqltypes.VARCHAR).alias(dim)]
    return [column.alias(dim)]


def _positions(
    record: RecordLike, entries: dict[str, _Entry], program: Program
) -> DuckDBPyRelation:
    """The labels of `breakpoint`: a position for each corner of the longest curve `program` reads."""
    longest = 0
    for name in program.parameters:
        entry = entries.get(name)
        if entry is not None and entry.curve is not None:
            longest = max(longest, _longest(record, entry))
    return record.con.sql(f"SELECT range::BIGINT AS {BREAKPOINT} FROM range({longest})")  # noqa: S608


def _longest(record: RecordLike, entry: _Entry) -> int:
    curves = record.attributes[entry.source].filter(col(BREAKPOINT).isnotnull())
    dims = [col(d) for d in record.schema.dimensions_of(entry.source)]
    counted = curves.aggregate("count(*) AS n", ", ".join(map(str, dims)) or None)
    ((longest,),) = counted.aggregate("coalesce(max(n), 0)").fetchall()
    return int(longest)


def _table(
    record: RecordLike,
    name: str,
    entry: _Entry,
    program: Program,
    flags: dict[str, Flags],
) -> DuckDBPyRelation:
    """The rows of relation or parameter `name`, as its dims flat and its values under `name`."""
    schema = record.schema
    if entry.values is not None:
        (key,) = entry.dims
        held = record.properties[key].filter(col(entry.source).isnotnull())
        value = col(entry.source).alias(entry.values)
        return held.project(*_flat(schema, key), value)
    rows = _rows(
        record, entry, flags.get(entry.source, Flags(frozenset(), frozenset()))
    )
    if entry.curve is not None:
        return _curve(schema, name, entry.dims, entry.curve, rows)
    typed = schema.duck_type(entry.spec)
    stored = rows.project(
        *(col(d) for d in entry.dims), col("value").cast(typed).alias("value")
    )
    missing = program.parameters[name].missing
    filled = _filled(record, entry, stored, missing)
    flat = [e for d in entry.dims for e in _flat(schema, d)]
    return filled.project(*flat, col("value").alias(name))


def _rows(record: RecordLike, entry: _Entry, flags: Flags) -> DuckDBPyRelation:
    """The record's rows of `entry` as its dims and `value`: a property's set rows, an attribute's settled."""
    if entry.subject is not None:
        held = record.properties[entry.subject].filter(_set(entry.source, entry.spec))
        return held.project(
            col(entry.subject),
            col(entry.source).alias("value"),
            lit(None).alias(BREAKPOINT),
        )
    labels = {d: record.dimensions[d] for d in entry.dims if d not in (BREAKPOINT,)}
    settled = settle(record.attributes[entry.source], labels, flags)
    if entry.curve is None:
        return settled.filter(col(BREAKPOINT).isnull())
    return settled.filter(col(BREAKPOINT).isnotnull())


def _set(column: str, spec: AttributeSpec | PropertySpec) -> Expression:
    """Whether a property row sets `column`: not NULL, and not NaN for a float."""
    held = col(column).isnotnull()
    if spec.dtype == "float":
        return held & ~col(column).isin(lit(float("nan")))
    return held


def _curve(
    schema: Schema,
    name: str,
    curved: tuple[str, ...],
    column: str,
    rows: DuckDBPyRelation,
) -> DuckDBPyRelation:
    """A curve's abscissae or ordinates, `column` of `rows`, each corner at its position in its curve."""
    dims = [d for d in curved if d != BREAKPOINT]
    position = (
        row_number().over(
            partition_by=[col(d) for d in dims], order_by=[col(BREAKPOINT)]
        )
        - 1
    ).alias(BREAKPOINT)
    value = col(column).cast(sqltypes.DOUBLE).alias(name)
    numbered = rows.project(*(col(d) for d in dims), position, value)
    return numbered.project(
        *(e for d in dims for e in _flat(schema, d)), col(BREAKPOINT), col(name)
    )


def _filled(
    record: RecordLike, entry: _Entry, stored: DuckDBPyRelation, missing: Any
) -> DuckDBPyRelation:
    """`stored` and a row at each coordinate it lacks where the schema's default differs from `missing`."""
    defaults = _defaults(record, entry, missing)
    if defaults is None:
        return stored
    missed = defaults.set_alias("f").join(
        stored.set_alias("h"),
        ex_all(col("f", d) == col("h", d) for d in entry.dims),
        how="anti",
    )
    return stored.union(missed)


def _defaults(
    record: RecordLike, entry: _Entry, missing: Any
) -> DuckDBPyRelation | None:
    """A row at every coordinate of `entry` whose default differs from `missing`, None where none does.

    A `default_by` decides per label of the one dimension whose properties
    it is keyed by, so only the labels of a differing category get rows.
    """
    schema = record.schema
    by = {key.partition(".")[0] for key in entry.spec.default_by}
    if len(by) > 1:
        msg = (
            f"{entry.source!r} has defaults by the categories of {sorted(by)}, and a table "
            "is filled by the categories of one dimension; key its `default_by` by one"
        )
        raise ValueError(msg)
    typed = schema.duck_type(entry.spec)
    every = _coordinates(record, entry.dims)
    subject = next(iter(by), "")
    keys = schema.categorizing(subject) if subject in entry.dims else ()
    if not keys:
        default = _default(schema, entry, (), ())
        if default is None or default == missing:
            return None
        value = lit(default).cast(typed).alias("value")
        return every.project(*(col(d) for d in entry.dims), value)
    held = record.properties[subject]
    combos = held.project(*(col(k) for k in keys)).distinct().fetchall()
    differing = [
        (combo, default)
        for combo in combos
        if (default := _default(schema, entry, keys, combo)) is not None
        and default != missing
    ]
    if not differing:
        return None
    defaults = values_relation(
        record.con,
        [*keys, "value"],
        [[*(lit(c) for c in combo), lit(d)] for combo, d in differing],
    ).set_alias("t")
    labelled = (
        held.set_alias("s")
        .join(
            defaults,
            ex_all(col("s", k).cast(sqltypes.VARCHAR) == col("t", k) for k in keys),
        )
        .project(
            col("s", subject).alias("_label"),
            col("t", "value").cast(typed).alias("value"),
        )
    )
    return (
        every.set_alias("c")
        .join(labelled.set_alias("d"), col("c", subject) == col("d", "_label"))
        .project(*(col("c", d) for d in entry.dims), col("d", "value"))
    )


def _default(
    schema: Schema, entry: _Entry, keys: tuple[str, ...], combo: tuple[Any, ...]
) -> Any:
    """`entry`'s default for a label of the categories `combo`, None where it has none."""
    name = f"{entry.subject}.{entry.source}" if entry.subject else entry.source
    categories = {k: str(c) for k, c in zip(keys, combo, strict=True) if c is not None}
    default = schema.default_for(name, **categories)
    if isinstance(default, float) and math.isnan(default):
        return None
    return default


def _coordinates(record: RecordLike, dims: tuple[str, ...]) -> DuckDBPyRelation:
    """Every coordinate over `dims`: the labels of each, crossed."""
    every = record.dimensions[dims[0]].project(col(dims[0]))
    for d in dims[1:]:
        every = every.cross(record.dimensions[d].project(col(d)))
    return every
