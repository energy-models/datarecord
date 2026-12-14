# SPDX-FileCopyrightText: datarecord contributors
#
# SPDX-License-Identifier: MIT

"""Hand-built layers, written beside the write path rather than through it.

A hand-built layer is claimed like any other, its files written directly by
the helpers here, and `HandBuilt.commit` writes its manifest last, listing
them under the schema the layer was started with.

Notes
-----
- [consuming a record](https://energy-models.github.io/datarecord/reference/tools/)
"""

from __future__ import annotations

import threading
from collections import defaultdict
from collections.abc import Callable, Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from itertools import product
from pathlib import Path
from typing import Any
from uuid import UUID

import duckdb
import pandas as pd

from datarecord.schema.schema import Schema
from datarecord.schema.specs import AttributeSpec, Dimension, PropertySpec
from datarecord.store.manifest import LayerFiles, Manifest
from datarecord.store.store import Claim, Revision, Store

TYPES = (
    "Bus",
    "Carrier",
    "Generator",
    "Line",
    "Link",
    "Load",
    "Process",
    "StorageUnit",
    "Store",
    "Transformer",
    "Widget",
)
"""The `ctype` labels `schema()` declares - every one a test writes."""

# No `ctype`: an attribute row is keyed by `name`, unique across every type
# (https://energy-models.github.io/datarecord/reference/format/#labels). The entity tables below keep it.
LONG_COLUMNS = [
    "entity",
    "bus",
    "snapshot",
    "scenario",
    "period",
    "attribute",
    "breakpoint",
    "value",
]


def write_attribute(
    layer: HandBuilt,
    attribute: str,
    rows: list[dict],
    *,
    snapshot_dtype="datetime64[ns]",
    connection: bool | None = None,
    row_group_size: int | None = None,
) -> None:
    """Write `attributes/<attribute>.parquet` in the long schema.

    Each row needs at least `name` and `value`; missing dimension columns
    default to NULL, i.e. "applies to the whole axis".
    A `bus` on any row marks a per-connection attribute, its `entity` and `bus`
    packed into the one `connection` struct column, NULL where both are -
    unless `connection` says otherwise, for an attribute over the `bus` dim
    itself; `breakpoint` marks a piecewise-linear one; neither is the ordinary
    component-level scalar.
    `row_group_size` splits the file into row groups of that many rows, in
    the order of `rows`.

    Notes
    -----
    - [wide and long rows](https://energy-models.github.io/datarecord/reference/data-model/#wide-and-long-rows)
    - [attributes over a multi-dim](https://energy-models.github.io/datarecord/reference/data-model/#a-multi-dimensions-column)
    """
    df = pd.DataFrame(rows)
    if connection is None:
        connection = "bus" in df
    df["attribute"] = attribute
    for col in LONG_COLUMNS:
        if col not in df:
            df[col] = None
    df["snapshot"] = pd.Series(df["snapshot"]).astype(snapshot_dtype)
    df["scenario"] = df["scenario"].astype("string")
    df["entity"] = df["entity"].astype("string")
    df["bus"] = df["bus"].astype("string")
    df["period"] = df["period"].astype("Int64")
    df["breakpoint"] = df["breakpoint"].astype("float64")
    df["value"] = df["value"].astype("float64")

    target = Path(layer.dir, "attributes")
    target.mkdir(parents=True, exist_ok=True)
    rel = duckdb.connect().from_df(df[LONG_COLUMNS])
    if connection:
        rel = rel.project(
            "CASE WHEN entity IS NULL AND bus IS NULL THEN NULL"
            " ELSE {'entity': entity, 'bus': bus} END AS connection,"
            " * EXCLUDE (entity, bus)"
        )
    rel.to_parquet(str(target / f"{attribute}.parquet"), row_group_size=row_group_size)


def _hashable(value: Any) -> Any:
    """A label as a dict key: a struct's fields as a tuple."""
    return tuple(value.values()) if isinstance(value, dict) else value


def _as_written(layer: HandBuilt, kind: str, name: str) -> pd.DataFrame:
    """The layer's file of `name` so far, else its parent's resolved one, else nothing.

    A layer restates an axis whole, so a first write in a child starts
    from what its parent resolves, properties and order included.
    """
    path = Path(layer.dir, kind, f"{name}.parquet")
    if path.exists():
        return pd.read_parquet(path)
    if layer.parent is None:
        return pd.DataFrame()
    record = layer.parent.record
    if name in record.schema.properties:
        rel = record.properties.get(name)
    else:
        rel = record.dimensions.get(name)
    if rel is None:
        return pd.DataFrame()
    frame = rel.df()
    enums = [c for c, t in frame.dtypes.items() if isinstance(t, pd.CategoricalDtype)]
    return frame.astype(dict.fromkeys(enums, object))


def restate(
    layer: HandBuilt,
    kind: str,
    name: str,
    rows: list[dict],
    *,
    drop: Sequence[Any] = (),
) -> None:
    """Write `{kind}/{name}.parquet` of `layer` whole, as a layer restates it.

    It starts from `_as_written`. A row of `rows` replaces the row of its label
    in place, a new label is appended, and a label in `drop` is left out.

    Notes
    -----
    - [deletion](https://energy-models.github.io/datarecord/reference/layers/#removing-labels)
    """
    old = _as_written(layer, kind, name)
    records = old.to_dict("records")
    at = {_hashable(r[name]): i for i, r in enumerate(records)}
    for row in rows:
        key = _hashable(row[name])
        if key in at:
            records[at[key]] = row
        else:
            at[key] = len(records)
            records.append(row)
    gone = {_hashable(k) for k in drop}
    kept = [r for r in records if _hashable(r[name]) not in gone]
    columns = list(dict.fromkeys([*old.columns, *(c for r in rows for c in r)]))
    frame = pd.DataFrame(kept, columns=columns)
    target = Path(layer.dir, kind)
    target.mkdir(parents=True, exist_ok=True)
    frame.to_parquet(target / f"{name}.parquet", index=False)


def write_multi_dim(layer: HandBuilt, multi: str, rows: list[dict]) -> None:
    """Restate `dimensions/<multi>.parquet` with `rows`, each keyed by the struct column, a dict.

    Notes
    -----
    - [where the rows live](https://energy-models.github.io/datarecord/reference/format/#where-a-value-lives)
    """
    restate(layer, "dimensions", multi, rows)


def unpacked(rel: Any, multi: str = "connection") -> pd.DataFrame:
    """A relation keyed by a multi-dim as pandas, its struct column spread flat.

    A numpy-backed pandas frame has no struct dtype, so the unnest happens on
    the DuckDB side.
    """
    return rel.project(f"unnest({multi}), * EXCLUDE ({multi})").df()


def _connection(row: dict) -> dict:
    """`row` with its `entity` and `bus` packed into the `connection` struct."""
    rest = {k: v for k, v in row.items() if k not in ("entity", "bus")}
    return {"connection": {"entity": row["entity"], "bus": row["bus"]}, **rest}


def write_connections(layer: HandBuilt, rows: list[dict]) -> None:
    """Restate `dimensions/connection.parquet` with `rows`, each needing `entity` and `bus`.

    No component type - one file holds every type's rows.

    Notes
    -----
    - [attributes over a multi-dim](https://energy-models.github.io/datarecord/reference/data-model/#a-multi-dimensions-column)
    - [where the rows live](https://energy-models.github.io/datarecord/reference/format/#where-a-value-lives)
    """
    restate(layer, "dimensions", "connection", [_connection(r) for r in rows])


def drop_connections(layer: HandBuilt, pairs: list[tuple[str, str]]) -> None:
    """Restate `dimensions/connection.parquet` without the `(entity, bus)` pairs.

    Notes
    -----
    - [attributes over a multi-dim](https://energy-models.github.io/datarecord/reference/data-model/#a-multi-dimensions-column)
    """
    gone = [{"entity": e, "bus": b} for e, b in pairs]
    restate(layer, "dimensions", "connection", [], drop=gone)


def write_component(layer: HandBuilt, ctype: str, rows: list[dict]) -> None:
    """Restate `dimensions/entity.parquet` with `rows`, each an entity of type `ctype`."""
    restate(layer, "dimensions", "entity", [{**r, "ctype": ctype} for r in rows])


def drop_entities(layer: HandBuilt, names: list[str]) -> None:
    """Restate `dimensions/entity.parquet` without `names`.

    Notes
    -----
    - [deletion](https://energy-models.github.io/datarecord/reference/layers/#removing-labels)
    """
    restate(layer, "dimensions", "entity", [], drop=names)


def write_axis(layer: HandBuilt, dim: str, rows: list[dict]) -> None:
    """Restate `dimensions/<dim>.parquet` with `rows`, each carrying `dim` and its properties.

    Notes
    -----
    - [the record format](https://energy-models.github.io/datarecord/reference/format/)
    """
    restate(layer, "dimensions", dim, rows)


def write_scenarios(layer: HandBuilt, rows: list[dict]) -> None:
    """Restate `dimensions/scenario.parquet`; each row needs `scenario`."""
    write_axis(layer, "scenario", rows)


def write_periods(layer: HandBuilt, rows: list[dict]) -> None:
    """Restate `dimensions/period.parquet`; each row needs `period`."""
    write_axis(layer, "period", rows)


def example(load):
    """A PyPSA example network, loaded offline once it is cached.

    PyPSA asks GitHub for a newer release on every netCDF import, without a
    timeout, so a stalled connection hangs the suite. Network requests are
    allowed only to download an example not cached yet, which PyPSA refuses
    with a `ValueError` while they are off.
    """
    import pypsa

    with pypsa.option_context("general.allow_network_requests", False):
        try:
            return load()
        except ValueError:
            pass
    return load()


def rename_components(n, ctype: str, suffix: str) -> None:
    """Suffix one type's member names, in `static` and every dynamic container.

    PyPSA's example networks scope names per component type - a `Load` named
    after its `Bus`, a `Generator` after its `Carrier` - which a record cannot
    represent, names being unique across types.
    `PyPSA.to_datarecord` rejects such a network rather than renaming it,
    so the suffix here is the test suite standing in for the caller that has to
    reconcile the two vocabularies.

    Both containers, because they are keyed by the same names: renaming only
    `static` would orphan every dynamic column, and so silently drop that
    attribute from the record. A stochastic network is keyed by
    `(scenario, name)`, so only the `name` level moves.

    The renamed level is cast back to the dtype it had: `rename` yields an
    `object` index where PyPSA's own is `str`, and `assert_networks_equal`
    compares index dtypes exactly - so without this the helper, not the code
    under test, would fail the round-trip.

    Notes
    -----
    - [a label is unique within its dim](https://energy-models.github.io/datarecord/reference/format/#labels)
    - [consuming a record](https://energy-models.github.io/datarecord/reference/tools/)
    """
    c = n.c[ctype]
    index = c.static.index
    nested = "name" in (index.names or []) and index.nlevels > 1
    if nested:
        level = index.get_level_values("name")
        renamed = {name: f"{name}{suffix}" for name in level}
        c.static.rename(index=renamed, level="name", inplace=True)
        c.static.index = c.static.index.set_levels(
            c.static.index.levels[index.names.index("name")].astype(level.dtype),
            level="name",
        )
        # Per *level*, which is what `rename` does on a MultiIndex - a
        # tuple-keyed mapping matches nothing and silently leaves the columns
        # pointing at names `static` no longer has.
        for frame in c.dynamic.values():
            frame.rename(columns=renamed, level="name", inplace=True)
        return
    renamed = {name: f"{name}{suffix}" for name in index}
    c.static.rename(index=renamed, inplace=True)
    c.static.index = c.static.index.astype(index.dtype)
    for frame in c.dynamic.values():
        frame.rename(columns=renamed, inplace=True)


@dataclass(frozen=True)
class HandBuilt:
    """A claimed layer a test writes the files of directly, a revision once committed.

    Attributes
    ----------
    schema
        What `commit` writes into the manifest.
    """

    claim: Claim
    schema: Schema

    @property
    def id(self) -> UUID:
        return self.claim.id

    @property
    def store(self) -> Store:
        return self.claim.store

    @property
    def dir(self) -> Path:
        return Path(self.store.layer_dir(self.id))

    @property
    def parent(self) -> Revision | None:
        """The revision the layer folds over, which a first restatement starts from."""
        return (
            None
            if self.claim.parent is None
            else self.store.revision(self.claim.parent)
        )

    def commit(self) -> Revision:
        """Write the manifest listing the layer's files, which makes it a revision."""
        files = LayerFiles(
            dimensions=tuple(
                sorted(p.stem for p in self.dir.glob("dimensions/*.parquet"))
            ),
            attributes=tuple(
                sorted(p.stem for p in self.dir.glob("attributes/*.parquet"))
            ),
        )
        manifest = Manifest(
            id=self.id,
            parent=self.claim.parent,
            schema=self.schema,
            files=files,
        )
        manifest.write(self.store.files, self.store.manifest_uri(self.id))
        return self.store.revision(self.id)


def empty_root(store: Store, schema: Schema) -> HandBuilt:
    """A new root layer under `schema`, for a test to hand-write.

    No public API writes files into a layer; this claims one beside the write
    path. Its layer holds nothing, the axis of a dim with `one_of` included: a
    label a property names is one a test adds.
    """
    return HandBuilt(store.claim(parent=None), schema)


def empty_child(parent: Revision, schema: Schema | None = None) -> HandBuilt:
    """A new child layer of `parent`, like `empty_root`, under `schema`, else the parent's.

    A hand-built layer is checked against no parent schema, so `schema` may be
    one `Claim.commit` refuses.
    """
    declared = parent.manifest.schema if schema is None else schema
    return HandBuilt(parent.store.claim(parent=parent), declared)


#: `ac_dc_meshed`'s custom columns, as its export declares them.
AC_DC_DECLARED = (
    "bus.country",
    "carrier.marginal_cost",
    "carrier.efficiency",
    "carrier.capital_cost",
)


def network_source(n, con, declare: Iterable[str] = (), **kwargs: Any):
    """`n` as `PyPSA.to_datarecord(n, con, **kwargs)` presents it, its custom columns `declare` names declared.

    A custom column `declare` lacks raises at the first read of the schema, so
    no test loses one to the warning.
    """
    from datarecord.tools.pypsa import PyPSA

    source = PyPSA.to_datarecord(n, con, raise_on_unknown=True, **kwargs)
    source.declare(declare)
    return source


def export_network(n, store: Store, declare: Iterable[str] = ()) -> Revision:
    """Write `n` as a new root of `store`, through the record layer's own writer, its custom columns `declare` names declared (`network_source`).

    Not `n.export_to_parquet`: that emits PyPSA's upstream manifest format,
    which is a different vocabulary from the schema a record declares.
    Going through `store.commit` means a test record is written exactly as
    `blocks` writes one.
    """
    source = network_source(n, store.workspace.con, declare)
    return store.commit(source, parent=None)


def widened(base: Schema, attribute: str) -> Schema:
    """`base` declaring one more attribute, shaped like its `p_nom`."""
    return Schema(
        **{
            **base.model_dump(),
            "attributes": {**base.attributes, attribute: base.attributes["p_nom"]},
        }
    )


def _default_attributes(dims: dict[str, Any], multi_dims: dict[str, dict[str, str]]):
    """The attributes tests write, declared over whichever dims are in play.

    Writing an attribute the schema does not declare is rejected, since its
    `dims` are what say which columns its file carries - so every attribute a
    test writes has to be declared, and these are the ones they write.

    Addressed over every declared dim rather than a narrower set, which is the
    widest shape and so the one that accepts any row a test writes.
    `efficiency` is the exception, being over the `connection` multi-dim where one
    is declared: that is what puts a `connection` struct column on its file.

    `weight` is the other, addressed by `scenario` alone - long rows of
    `attributes/weight.parquet` like any attribute, whatever its `dims`.
    """
    varying = {"entity", *dims}
    connection = "connection" if "connection" in multi_dims else "entity"
    # A dim named like a field of the connection would clash with its keyword.
    per_connection = set(dims) - set(multi_dims.get(connection, ()))
    declared = {
        "p_nom": AttributeSpec(dtype="float", dims=varying),
        "e_nom": AttributeSpec(dtype="float", dims=varying),
        "p_max_pu": AttributeSpec(dtype="float", dims=varying),
        "p_min_pu": AttributeSpec(dtype="float", dims=varying),
        "marginal_cost": AttributeSpec(dtype="float", dims=varying, breakpoints=True),
        "efficiency": AttributeSpec(dtype="float", dims={connection, *per_connection}),
    }
    if "scenario" in dims:
        declared["weight"] = AttributeSpec(
            dtype="float",
            dims={"scenario"},
            description="How much this scenario counts in the expectation.",
        )
    return declared


def schema(
    *,
    partial: set[str] = {"scenario", "connection"},
    attributes: dict[str, dict[str, AttributeSpec]] | None = None,
    dims: dict[str, Any] = {
        "snapshot": "datetime",
        "period": "int",
        "scenario": "str",
    },
    multi_dims: dict[str, dict[str, str]] = {
        "connection": {"entity": "entity", "bus": "bus"}
    },
) -> Schema:
    """A schema shaped like the PyPSA records most tests build on.

    Defaults follow `PyPSA.to_datarecord` in the `entity` axis carrying the
    `ctype` property, which refers to the dimension `ctype` listing `TYPES`, and
    add a `connection` multi-dimension over `(entity, bus)` and three declared dimensions. Override `partial` to pin a
    different layering granularity, `dims` to declare another axis by its
    dtype or as a `Dimension`, `multi_dims` to
    declare a different sparse relation.

    A multi-dim's fields are declared dims. `entity` is always `partial`, so
    a layer patches one component's value without restating the rest, and
    `connection` is by default, as the PyPSA tool declares it, so the same
    holds per connection.

    Notes
    -----
    - [the schema](https://energy-models.github.io/datarecord/reference/schema/)
    - [multi-dims](https://energy-models.github.io/datarecord/reference/data-model/#multi-dimensions)
    """
    # Callers declare per type, which is how a modelling framework thinks; the
    # schema stores one spec per attribute, record-wide. Flattening here keeps
    # the tests readable and is exactly what a tool does on the way in.
    flat: dict[str, AttributeSpec] = {}
    for attrs in (attributes or {}).values():
        for attr, spec in attrs.items():
            flat.setdefault(attr, spec)
    # Declared whether or not a caller named them: a test writing `p_max_pu`
    # needs it declared.
    for attr, spec in _default_attributes(dims, multi_dims).items():
        flat.setdefault(attr, spec)
    # Fields are declared as dims here rather than assumed, which lets a caller
    # pass a multi-dim over fields that are not called `bus`.
    fields = {c for over in multi_dims.values() for c in over}
    declared = {
        "entity": "str",
        **{c: "str" for c in fields},
        **dims,
    }
    return Schema(
        dimensions={
            **{
                d: t if isinstance(t, Dimension) else Dimension(dtype=t)
                for d, t in declared.items()
            },
            "ctype": Dimension(one_of=TYPES),
            **{m: Dimension(over=over) for m, over in multi_dims.items()},
        },
        properties={"entity": {"ctype": PropertySpec(one_of="ctype")}},
        attributes=flat,
        # The default names `connection`, which a caller's own `multi_dims` may drop.
        partial=frozenset(
            p for p in {"entity", *partial} if p in declared or p in multi_dims
        ),
    )


def relation(revision, attribute: str):
    """The resolved long relation for one attribute, as a DuckDB relation.

    A test helper rather than a `Revision` method: `Revision` presents its data
    through `.record` (a `Record`), and a DuckDB-shaped accessor beside it would
    duplicate `record.attributes[attr]`. Tests want relations because they
    assert on `.df()`, so the affordance lives here.
    """
    return revision.record.attributes[attribute]


def broadcast(record, attribute: str, *dims: str) -> dict[tuple, Any]:
    """`attribute`'s value per coordinate over `dims`, by the broadcast rule.

    A row reaches every label of a dim it leaves NULL, or every tuple of a
    multi-dim, which reads as the tuple of its fields. At each coordinate the row
    naming the union of the dims every row reaching it names wins; a coordinate
    where no single row names that union fails the test.
    """

    def label(value: Any) -> Any:
        return tuple(value.values()) if isinstance(value, dict) else value

    def axis(d: str) -> duckdb.DuckDBPyRelation:
        return record.dimensions[d]

    labels = {d: [label(c) for (c,) in axis(d).project(d).fetchall()] for d in dims}
    reaching: dict[tuple, list[tuple[frozenset, Any]]] = defaultdict(list)
    for *raw, value in record.attributes[attribute].project(*dims, "value").fetchall():
        at = [label(c) for c in raw]
        named = frozenset(d for d, c in zip(dims, at, strict=True) if c is not None)
        reach = [labels[d] if c is None else [c] for d, c in zip(dims, at, strict=True)]
        for full in product(*reach):
            reaching[full].append((named, value))
    resolved = {}
    for full, rows in reaching.items():
        union = frozenset().union(*(named for named, _ in rows))
        winners = [value for named, value in rows if named == union]
        assert len(winners) == 1, f"at {full} no one row names {set(union)}: {rows}"
        resolved[full] = winners[0]
    return resolved


def in_threads(n: int, fn: Callable[[int], Any]) -> list[Any]:
    """Run `fn(i)` in `n` threads released together, and return the results."""
    barrier = threading.Barrier(n)

    def run(i: int) -> Any:
        barrier.wait()
        return fn(i)

    with ThreadPoolExecutor(n) as pool:
        return list(pool.map(run, range(n)))


def scratch_tables(con: duckdb.DuckDBPyConnection) -> set[str]:
    """The temporary tables left on `con`."""
    rows = con.execute(
        "SELECT table_name FROM duckdb_tables() WHERE temporary"
    ).fetchall()
    return {table for (table,) in rows}


def nested_tables(con: duckdb.DuckDBPyConnection, parent: str) -> dict[str, set[str]]:
    """`schema -> its tables` for each schema nested in `parent`, an empty one included.

    `duckdb_tables().schema_name` is only the innermost schema's name, so the
    parent is read off `duckdb_schemas()`.
    """
    rows = con.execute(
        "SELECT s.schema_name, t.table_name FROM duckdb_schemas() s"
        " LEFT JOIN duckdb_tables() t ON t.schema_oid = s.oid"
        " WHERE s.parent_schema = ?",
        [parent],
    ).fetchall()
    found: dict[str, set[str]] = defaultdict(set)
    for schema, table in rows:
        found[schema].update({table} - {None})
    return dict(found)
