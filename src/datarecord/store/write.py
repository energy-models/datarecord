# SPDX-FileCopyrightText: datarecord contributors
#
# SPDX-License-Identifier: MIT

"""Writing a whole record as a layer.

A `LayerData` hands over relations and this module turns them into parquet;
producing one from a framework's own object is a tool's job.

Notes
-----
- [writing a whole record](https://energy-models.github.io/datarecord/reference/layers/)
- [consuming a record](https://energy-models.github.io/datarecord/reference/tools/)
- [module layout](https://energy-models.github.io/datarecord/development/package/)
"""

from __future__ import annotations

from dataclasses import replace
from functools import cached_property, partial
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import uuid4

from duckdb import ColumnExpression as col
from duckdb import ConstantExpression as lit
from duckdb import StarExpression as star

from datarecord.duck import anchored, as_relation, fn, null_safe, write_parquet
from datarecord.protocols import LayerData, RecordLike, Relations
from datarecord.resolve.axes import (
    Axes,
    one_of_axis,
    refuse_one_of_file,
    refuse_twice,
    refuse_unheld,
    removed_labels,
)
from datarecord.resolve.owner_map import stored_owner_map_rows
from datarecord.resolve.record import Record
from datarecord.resolve.sources import (
    OWNER_MAP_ROWS_FILE,
    DirectorySource,
    refuse_foreign_columns,
)
from datarecord.schema.schema import DERIVED, Schema, cast_declared
from datarecord.settle import unsettled
from datarecord.store.manifest import LayerFiles, Manifest

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from duckdb import DuckDBPyConnection, DuckDBPyRelation

    from datarecord.resolve.sources import LayerSource
    from datarecord.store.store import Workspace


def layer_data(source: LayerData | RecordLike, con: DuckDBPyConnection) -> LayerData:
    """Return `source` as the `LayerData` the writer reads, planned on `con`.

    A `RecordLike` is wrapped in a thin adapter reading its `Relations`
    through the same enumerate-and-read pairs.

    Notes
    -----
    - [LayerData](https://energy-models.github.io/datarecord/reference/layers/#layerdata)
    """
    if isinstance(source, LayerData):
        return source
    return _RecordLikeAsLayerData(source, con)


def _with_parents_properties(
    read: Callable[[str], DuckDBPyRelation | None],
    parent: Record,
    schema: Schema,
    con: DuckDBPyConnection,
    dim: str,
) -> DuckDBPyRelation | None:
    """`read(dim)` with each declared property column it lacks taken from `parent`."""
    axis = read(dim)
    held = parent.properties.get(dim)
    if axis is None or held is None:
        return axis
    declared = schema.properties.get(dim, {})
    missing = [c for c in held.columns if c in declared and c not in axis.columns]
    return _joined_by_label(axis, held, dim, missing, con)


def _joined_by_label(
    axis: DuckDBPyRelation,
    values: DuckDBPyRelation,
    dim: str,
    columns: Sequence[str],
    con: DuckDBPyConnection,
) -> DuckDBPyRelation:
    """`axis` with `columns` of `values` left-joined on `dim`, in `axis`'s row order.

    The `ORDER BY` is the outermost clause, since a join defines no order.
    """
    if not columns:
        return axis
    _dr_joined = (
        axis.project(star(), fn.row_number().over().alias("_row"))
        .set_alias("a")
        .join(values.set_alias("p"), null_safe("a", "p", (dim,)), how="left")
        .project(
            col("a", "_row"),
            *(col("a", c) for c in axis.columns),
            *(col("p", c) for c in columns),
        )
    )
    return anchored(
        con.sql("SELECT * EXCLUDE (_row) FROM _dr_joined ORDER BY _row"), _dr_joined
    )


def write_layer(
    data: LayerData,
    base: str,
    workspace: Workspace,
    *,
    parent: Record | None = None,
    owner_rows_from: LayerSource | None = None,
) -> LayerFiles:
    """Write `data`'s files into the layer directory `base`, and return what it wrote.

    Only the data: the manifest listing the files is the caller's to write
    after, and until it is there no read reaches them. Keys are looked up one
    at a time and each file written before the next is built, so a
    lazily-building source does one read per file rather than one per key up
    front. A failed write leaves the files it wrote, which no manifest lists.
    Last, `owner_map_rows.parquet` holds the owner-map rows of the shapes
    `stored_owner_map_rows` keeps.

    Parameters
    ----------
    data
        The layer's contents, validated against its own schema as each frame is
        built.
    parent
        The revision's record the layer folds over; none for a root or a
        standalone record. A declared property column an axis lacks takes
        `parent`'s values.
    owner_rows_from
        The source `data` is, whose owner-map rows `owner_map_rows.parquet`
        takes where it keeps them, as a staging area does; none aggregates
        them from the files written.

    Raises
    ------
    ValueError
        If a long frame is missing a long-schema column, or the schema
        declares a dimension no frame carries - either would make the fold
        misresolve the layer.
        If a multi-dimension's tuple or a property that refers to a dimension names
        a label dead after the layer, in a subject the layer restates or whose
        rows name a label the layer removes.
        If `data` hands over an attribute or an axis the schema does not
        declare, or the axis of a dimension with `one_of`, whose axis is the
        schema's list.
        If a column's type does not fit its dtype, naming the attribute,
        property or dimension that declares the column, and the dtype.
        If two rows of one attribute cover one coordinate and both name the
        same dimensions, or each names a dimension the other leaves NULL, naming the
        attribute and the coordinate.
        If an axis file holds one label twice, naming it, or orders
        its parent's labels otherwise than the parent, naming the first label
        out of place.
        If a multi-dimension's tuple has some fields NULL and not all, naming the
        file, judged on the file as written.
        If a multi-dimension's tuple names a label that the layer's final axis of
        that dimension does not hold, naming the multi-dimension, the field and up to
        three such labels.
        If an attribute row names a label or a tuple that the layer's final
        axis of that dimension does not hold, naming the dimension and up to three such
        labels.

    Notes
    -----
    - [the long schema](https://energy-models.github.io/datarecord/reference/format/#attributesattrparquet)
    - [writing a whole record](https://energy-models.github.io/datarecord/reference/layers/)
    - [the store](https://energy-models.github.io/datarecord/reference/store/#store)
    - [`owner_map_rows.parquet`](https://energy-models.github.io/datarecord/reference/format/#owner_map_rowsparquet)
    - [property columns a layer omits](https://energy-models.github.io/datarecord/reference/layers/#property-columns-a-layer-omits)
    """
    schema = data.schema
    con = workspace.con
    written: dict[str, list[str]] = {"dimensions": [], "attributes": []}

    def _written(
        read: Callable[[str], DuckDBPyRelation | None], kind: str, name: str
    ) -> DuckDBPyRelation | None:
        """`read(name)`, called once, validated, written and read back; `None` where it is."""
        rel = read(name)
        if rel is None:
            return None
        _validate_frame(rel, kind, name, schema)
        frame = con.read_parquet(_write_frame(rel, base, kind, name, schema, con))
        multi_dims = (
            schema.multi_dimensions_of(name)
            if kind == "attributes"
            else {name} & set(schema.multi_dimensions)
        )
        schema.refuse_partial_tuples(
            multi_dims, frame, carrier=f"{kind}/{name}.parquet"
        )
        return frame

    refuse_one_of_file(schema, data.axes(), "the layer")
    axis = (
        data.axis
        if parent is None
        else partial(_with_parents_properties, data.axis, parent, schema, con)
    )
    for dim in sorted(data.axes(), key=schema.multi_dimensions.__contains__):
        frame = _written(axis, "dimensions", dim)
        if frame is None:
            continue
        written["dimensions"].append(dim)
        file = f"dimensions/{dim}.parquet"
        refuse_twice(frame, [dim], file)
        before = _parent_axis(parent, schema, dim, con)
        if before is not None:
            _refuse_reordered(frame, before, dim, file)
    held: Callable[[str], DuckDBPyRelation | None]
    held = partial(_parent_axis, parent, schema, con=con)
    if data.axes():
        dims = LayerFiles(dimensions=tuple(written["dimensions"]))
        layer = _as_layer(base, schema, dims, workspace)
        parents = [] if parent is None else parent.sources
        axes = Axes.resolve([*parents, layer])
        held = axes.get
        for dim in written["dimensions"]:
            if dim not in schema.multi_dimensions:
                continue
            file = f"dimensions/{dim}.parquet"
            refuse_unheld(
                axes[dim],
                schema,
                [dim],
                held,
                file,
                staged=False,
                subject=dim,
            )
    frames: dict[str, DuckDBPyRelation] = {}
    for attribute in data.attributes():
        frame = _written(data.attribute, "attributes", attribute)
        if frame is None:
            continue
        written["attributes"].append(attribute)
        frames[attribute] = frame
        file = f"attributes/{attribute}.parquet"
        _refuse_unordered(frame, attribute, schema)
        _refuse_broken_lists(frame, attribute, schema)
        refuse_unheld(
            frame, schema, schema.dimensions_of(attribute), held, file, staged=False
        )
    _refuse_split_groups(frames, schema)
    files = LayerFiles(
        dimensions=tuple(written["dimensions"]), attributes=tuple(written["attributes"])
    )
    if data.axes():
        _require_living_references(parent, layer, axes)
    whole = _as_layer(base, schema, files, workspace)
    stored = stored_owner_map_rows(whole, owner_rows_from)
    if stored is None:
        return files
    rows, masks = stored
    write_parquet(rows, whole.uri(OWNER_MAP_ROWS_FILE), con, ordered=True)
    return replace(files, owner_map_rows=masks)


def _as_layer(
    base: str, schema: Schema, files: LayerFiles, workspace: Workspace
) -> DirectorySource:
    """The layer at `base` as written so far, `files` under `schema`, read as one layer."""
    manifest = Manifest(id=uuid4(), parent=None, schema=schema, files=files)
    return DirectorySource(base, manifest, workspace, manifest.id)


def _write_frame(
    rel: DuckDBPyRelation,
    base: str,
    kind: str,
    name: str,
    schema: Schema,
    con: DuckDBPyConnection,
) -> str:
    """Write `rel` as `{kind}/{name}.parquet` under `base`, unmaterialised; return its URI.

    Columns are cast to their declared types on the way out, so a reader can
    trust them. Before that, a column whose type does not fit its declared
    type (`takes`) is refused, judged by the relation's types, not its rows.

    `DERIVED` is dropped here rather than in the callers, so a column a source
    happens to carry cannot reach a file by a path that forgot to strip it.

    Raises
    ------
    ValueError
        As `Schema.require_takes` does.

    Notes
    -----
    - [relations](https://energy-models.github.io/datarecord/reference/record/#relations)
    - [writing a whole record](https://energy-models.github.io/datarecord/reference/layers/)
    """
    file = f"{kind}/{name}.parquet"
    uri = f"{base}{file}"
    if "://" not in uri:
        Path(uri).parent.mkdir(parents=True, exist_ok=True)
    unwritable = [c for c in DERIVED if c in rel.columns]
    if unwritable:
        rel = rel.project(star(exclude=unwritable))
    subject = name if kind == "dimensions" else None
    attribute = name if kind == "attributes" else None
    rel = schema.require_takes(rel, file, subject, attribute)
    rel = cast_declared(schema, rel, subject, attribute)
    write_parquet(rel, uri, con, ordered=kind == "dimensions")
    return uri


def _refuse_broken_lists(rel: DuckDBPyRelation, attribute: str, schema: Schema) -> None:
    """Refuse a list whose position does not run 0 to n-1 at its coordinate, or whose value is NULL.

    The read takes a coordinate's rows as its list, in position order, so a
    gap would be a row no layer wrote, and a NULL value one no default fills.
    Two rows at one number are `refuse_twice`'s.

    Raises
    ------
    ValueError
        Naming the attribute and the first coordinate whose list is broken.
    """
    position = schema.attributes[attribute].position
    if position is None:
        return
    dims = schema.dimensions_of(attribute)
    numbered = col(position)
    broken = rel.aggregate(
        [
            *map(col, dims),
            fn.min(numbered).alias("_first"),
            fn.max(numbered).alias("_last"),
            fn.count(numbered).alias("_numbered"),
            fn.count(lit(1)).alias("_rows"),
            fn.bool_or(col("value").isnull()).alias("_null"),
        ],
        ", ".join(f'"{d}"' for d in dims),
    ).filter("_first <> 0 OR _last <> _rows - 1 OR _numbered <> _rows OR _null")
    rows = broken.limit(1).fetchall()
    if not rows:
        return
    *at, first, last, numbered_rows, total, null = rows[0]
    coordinate = ", ".join(f"{d}={v}" for d, v in zip(dims, at, strict=True))
    why = (
        "a value is NULL, and a list holds a value at every number"
        if null and numbered_rows == total and first == 0 and last == total - 1
        else f"its {position} runs {first}..{last} over {total} rows, "
        f"{total - numbered_rows} of them NULL; a list numbers its rows 0 to n-1"
    )
    msg = f"attributes/{attribute}.parquet at {coordinate or 'every coordinate'}: {why}"
    raise ValueError(msg)


def _refuse_split_groups(frames: dict[str, DuckDBPyRelation], schema: Schema) -> None:
    """Refuse a layer writing an attribute of a group without the others, or at other rows.

    The attributes over one position with the same dimensions (`Schema.group_of`)
    are read as the columns of one list, so a layer that wrote one alone, or
    at a coordinate or number the others lack, would leave a fold pairing a
    deeper layer's x with a shallower layer's y.

    Raises
    ------
    ValueError
        Naming the group, and the attribute missing or the first row one
        member holds and another lacks.
    """
    seen: set[tuple[str, ...]] = set()
    for attribute in frames:
        group = schema.group_of(attribute)
        if len(group) == 1 or group in seen:
            continue
        seen.add(group)
        missing = [a for a in group if a not in frames]
        if missing:
            msg = (
                f"the layer writes {sorted(set(group) - set(missing))} without "
                f"{missing}, which are over the same position with the same "
                f"dimensions; write a group's attributes together"
            )
            raise ValueError(msg)
        keys = [*schema.dimensions_of(attribute), schema.point_index(attribute)]
        first, *others = group
        for other in others:
            for a, b in ((first, other), (other, first)):
                held = frames[a].project(*map(col, keys))
                lacking = held.except_(frames[b].project(*map(col, keys)))
                row = lacking.limit(1).fetchall()
                if row:
                    at = ", ".join(
                        f"{k}={v}" for k, v in zip(keys, row[0], strict=True)
                    )
                    msg = (
                        f"{a!r} holds a row at {at} that {b!r} lacks; the "
                        f"attributes of group {list(group)} hold the same rows"
                    )
                    raise ValueError(msg)


def _refuse_unordered(rel: DuckDBPyRelation, attribute: str, schema: Schema) -> None:
    """Refuse two rows of `attribute` covering one coordinate where neither is more specific.

    Two rows cover one coordinate where they agree on every dimension both name. A
    row is more specific than another where it names every dimension the other
    names, and more. Of the rows covering a coordinate, a read keeps the one
    naming every dimension the others name, so where two name the same dimensions, or each
    names a dimension the other leaves NULL and no row there names both, it has none
    to keep. A record holding rows of several layers, flattened into one,
    holds such a row wherever two of them cross. `breakpoint` is part of a
    row, so the rows of one curve are no such pair.

    Rows naming the same dimensions are found by `refuse_twice` over the dimensions,
    crossing ones by `unsettled`. `rel` is the file as written, so the source
    is built only once, and only its dimensions and `breakpoint` are read.

    Raises
    ------
    ValueError
        Naming the attribute and one coordinate both rows cover.

    Notes
    -----
    - [the broadcast rule](https://energy-models.github.io/datarecord/reference/data-model/#the-broadcast-rule)
    """
    dims = schema.dimensions_of(attribute)
    refuse_twice(
        rel,
        [*dims, schema.point_index(attribute)],
        f"attributes/{attribute}.parquet",
        "they name the same dimensions, so neither is the more specific there. Keep "
        "one of them (https://energy-models.github.io/datarecord/reference/data-model/#the-broadcast-rule)",
    )
    for a, b, meets in unsettled(rel, dims):
        rows = meets.limit(1).fetchall()
        if not rows:
            continue
        coordinate = ", ".join(
            f"{d}={v}" for d, v in zip(dims, rows[0], strict=True) if d in a | b
        )
        msg = (
            f"attributes/{attribute}.parquet holds a row naming {[d for d in dims if d in a]} "
            f"and one naming {[d for d in dims if d in b]} that both cover {coordinate}; "
            f"neither names every dimension the other does and no row there names both, "
            f"so neither is the more specific there. Name the labels of one of "
            f"them row by row, leaving that coordinate out, or add a row naming "
            f"both (https://energy-models.github.io/datarecord/reference/data-model/#the-broadcast-rule)"
        )
        raise ValueError(msg)


def _refuse_reordered(
    rel: DuckDBPyRelation, parent: DuckDBPyRelation, dim: str, file: str
) -> None:
    """Refuse a restatement ordering the labels it shares with `parent` otherwise.

    Only the relative order of the labels both hold is compared, so a new
    label may sit anywhere. The labels are ranked by each side's row order,
    and the first label, in the restatement's order, whose two ranks differ
    is named.

    Raises
    ------
    ValueError
        Naming the file and that label.

    Notes
    -----
    - [axis order](https://energy-models.github.io/datarecord/reference/data-model/#dimensions-and-labels)
    """
    mine = rel.project(col(dim), fn.row_number().over().alias("_mine"))
    theirs = parent.project(col(dim), fn.row_number().over().alias("_theirs"))
    shared = (
        mine.set_alias("m")
        .join(theirs.set_alias("t"), col("m", dim) == col("t", dim))
        .project(col("m", dim).alias(dim), col("_mine"), col("_theirs"))
    )
    ranked = shared.project(
        col(dim),
        col("_mine"),
        fn.row_number().over(order_by=[col("_mine")]).alias("_a"),
        fn.row_number().over(order_by=[col("_theirs")]).alias("_b"),
    )
    first = (
        ranked.filter(col("_a") != col("_b"))
        .order("_mine")
        .project(col(dim))
        .limit(1)
        .fetchall()
    )
    if first:
        msg = (
            f"{file} puts {dim} {first[0][0]!r} out of its parent's order; a "
            f"restatement keeps the order of the labels its parent holds and "
            f"places a new one anywhere (https://energy-models.github.io/datarecord/reference/data-model/#dimensions-and-labels)"
        )
        raise ValueError(msg)


def _parent_axis(
    parent: Record | None, schema: Schema, name: str, con: DuckDBPyConnection
) -> DuckDBPyRelation | None:
    """`parent`'s axis `name`, `None` where there is none; a `one_of` dimension's is `schema`'s list.

    The axis every read of `parent` takes, its labels alone; a declared dimension
    without rows is an empty one, which holds nothing as `None` does.
    """
    if name in schema.one_of_dimensions:
        return one_of_axis(schema, name, con)
    if parent is None or name not in parent.dimensions:
        return None
    return parent.dimensions[name]


def _require_living_references(
    parent: Record | None, layer: LayerSource, axes: Axes
) -> None:
    """Reject a layer leaving a reference to a dead label in a subject it touches.

    A reference is a multi-dimension tuple's field over a dimension, or a property
    that refers to a dimension. A property's subject the layer restates is
    checked whole, in its final state, against every dead label; any other
    reference only for the labels the layer removes, its parent's axis minus
    its restatement. A restated multi-dimension's tuples `refuse_unheld`
    already holds to the final axes. Removing a label restates every
    multi-dimension naming it without its tuples, which `WorkingRecord.remove` writes, and a
    property holding it must be cleared first; a layer written otherwise
    carries both itself. A property an ancestor left dangling thus fails the
    next layer restating its subject, which can drop or repair it.

    Raises
    ------
    ValueError
        Naming up to three such rows per reference.

    Notes
    -----
    - [deletion](https://energy-models.github.io/datarecord/reference/layers/#removing-labels)
    """
    schema = axes.schema
    touched = layer.axes()
    references = [
        *(
            (m, f, col("t", m)[f], d, False)
            for m in schema.multi_dimensions
            for f, d in schema.over(m).items()
        ),
        *(
            (s, p, col("t", p), d, s in touched)
            for (s, p), d in schema.one_of_properties().items()
        ),
    ]
    referenced = {r[3] for r in references}
    whole = any(r[4] for r in references)
    killed = {}
    for dim in layer.axes() & referenced:
        before = _parent_axis(parent, schema, dim, layer.workspace.con)
        now = layer.axis(dim)
        if before is None or now is None:
            continue
        gone = removed_labels(before, now, dim)
        if gone.limit(1).fetchall():
            killed[dim] = gone
    if not whole and not killed:
        return
    problems = []
    for subject, column, label, dim, restated in references:
        dead = axes.dead.get(dim)
        resolved = axes.get(subject)
        stored = subject if subject in schema.multi_dimensions else column
        if dead is None or resolved is None or stored not in resolved.columns:
            continue
        labels = dead if restated else killed.get(dim)
        if labels is None:
            continue
        hits = [
            h
            for (h,) in resolved.set_alias("t")
            .join(labels.set_alias("x"), label == col("x", dim), how="semi")
            .project(col(subject))
            .limit(3)
            .fetchall()
        ]
        if hits:
            problems.append(f"{subject} {hits} name a removed {dim} in {column!r}")
    if problems:
        msg = (
            f"{'; '.join(problems)}; removing a label removes the tuples naming "
            f"it and leaves no property holding it, so restate those multi-dimensions "
            f"without the tuples and clear those properties (https://energy-models.github.io/datarecord/reference/layers/#removing-labels)"
        )
        raise ValueError(msg)


def _validate_frame(
    rel: DuckDBPyRelation, kind: str, name: str, schema: Schema
) -> None:
    """Check one frame is shaped for the fold to resolve it.

    Structural only: a long frame carries a column per dimension of its attribute, and a
    `dimensions/` frame carries its dimension's column. Values
    are not checked - which labels and attribute names are valid
    belongs to whatever vocabulary the schema declares, and the record layer
    knows none.

    Each file carries a column per dimension of its own attribute, so two files'
    columns differ and neither need hold every declared dimension.

    Reads the schema rather than the rows, so validating an unmaterialised
    relation costs nothing.

    Notes
    -----
    - [the Record protocol](https://energy-models.github.io/datarecord/reference/record/)
    - [attributes over a multi-dimension](https://energy-models.github.io/datarecord/reference/data-model/#a-multi-dimensions-column)
    - [the schema](https://energy-models.github.io/datarecord/reference/schema/)
    - [partial](https://energy-models.github.io/datarecord/reference/layers/#partial)
    """
    columns = set(rel.columns)

    if kind == "attributes":
        # An attribute's shape comes from its spec, so one the schema does not
        # declare has no shape to check it against - and writing it would put a
        # file in `attributes/` that no read path knows the columns of.
        if name not in schema.attributes:
            msg = (
                f"attributes/{name}.parquet is not a declared attribute; its `dims` "
                f"are what say which columns the file carries (https://energy-models.github.io/datarecord/reference/schema/#attributes)"
            )
            raise ValueError(msg)
        required = set(schema.long_columns_for(name))
        missing = sorted(required - columns)
        if missing:
            msg = (
                f"attributes/{name}.parquet is missing long-schema columns {missing}; "
                f"the resolved relation needs {sorted(required)} (https://energy-models.github.io/datarecord/reference/format/#attributesattrparquet)"
            )
            raise ValueError(msg)
        # Nor anything else: a dim the attribute is not addressed by
        # would be a column the read path never projects, written as a fact
        # about a value that does not have one. Reported rather than dropped,
        # since a source emitting one disagrees with the schema about what the
        # attribute is - the source's bug to fix.
        extra = sorted(columns - required)
        if extra:
            msg = (
                f"attributes/{name}.parquet carries columns {extra} the attribute is "
                f"not addressed by; its `dims` say {sorted(required)} (https://energy-models.github.io/datarecord/reference/format/#attributesattrparquet)"
            )
            raise ValueError(msg)
        schema.check_multi_dimension_columns(
            schema.multi_dimensions_of(name), rel, carrier=f"attributes/{name}.parquet"
        )
        return

    if kind == "dimensions":
        if name not in schema.dimensions:
            msg = (
                f"dimensions/{name}.parquet is not a declared dimension; a descendant "
                f"declaring it would read these labels (https://energy-models.github.io/datarecord/reference/layers/#what-a-layer-may-contain)"
            )
            raise ValueError(msg)
        if name not in columns:
            msg = f"dimensions/{name}.parquet is missing its column {name!r} (https://energy-models.github.io/datarecord/reference/format/#where-a-value-lives)"
            raise ValueError(msg)
        refuse_foreign_columns(
            columns, {name, "order_key"}, schema, name, f"dimensions/{name}.parquet"
        )
        if name in schema.multi_dimensions:
            schema.check_multi_dimension_columns(
                [name], rel, carrier=f"dimensions/{name}.parquet"
            )


class _RecordLikeAsLayerData:
    """A `RecordLike` read through `LayerData`'s enumerate-and-read pairs.

    The adapter that lets `write_layer` stay one code path over raw
    relations: a framework's `to_datarecord()` hands over `Relations`, one
    lookup per key exactly as `write_layer` already does, so this wraps each
    mapping rather than eagerly converting it. `con` is what each relation is
    checked to be planned on (`as_relation`).

    Notes
    -----
    - [LayerData](https://energy-models.github.io/datarecord/reference/layers/#layerdata)
    """

    def __init__(self, source: RecordLike, con: DuckDBPyConnection) -> None:
        self._source = source
        self._con = con

    @property
    def schema(self) -> Schema:
        return self._source.schema

    @cached_property
    def _dims(self) -> Relations:
        """Return the source's `dimensions`, enumerated once per adapter.

        A `RecordLike`'s mappings may be properties that re-enumerate the whole
        source on each access, which per key would be quadratic in the keys, so
        `_properties` and `_attributes` are kept the same way.
        """
        return self._source.dimensions

    @cached_property
    def _properties(self) -> Relations:
        return self._source.properties

    @cached_property
    def _attributes(self) -> Relations:
        return self._source.attributes

    def _read(self, frames: Relations, key: str) -> DuckDBPyRelation | None:
        if key not in frames:
            return None
        return as_relation(frames[key], self._con)

    def axes(self) -> set[str]:
        """The source's dimensions but those with `one_of`, whose axis a `RecordLike` answers from the schema.

        Raises
        ------
        ValueError
            As `_require_one_of_axis` does.
        """
        return self._axes

    @cached_property
    def _axes(self) -> set[str]:
        one_of = set(self._dims) & set(self.schema.one_of_dimensions)
        for dim in sorted(one_of):
            self._require_one_of_axis(dim)
        return set(self._dims) - one_of

    def _require_one_of_axis(self, dim: str) -> None:
        """Refuse the source's axis of `dim`, a dimension with `one_of`, unless it is the list.

        Dropped rather than written, it may differ from the list only by
        nothing: the same labels in the same order.

        Raises
        ------
        ValueError
            Naming `dim` and whether the axis holds NULL, the labels it
            repeats, lacks or adds, or else the order it holds them in.

        Notes
        -----
        - [a dimension with one_of](https://energy-models.github.io/datarecord/reference/data-model/#a-dimension-with-one_of)
        """
        rel = as_relation(self._dims[dim], self._con)
        given = [
            None if label is None else str(label)
            for (label,) in rel.project(col(dim)).fetchall()
        ]
        expected = list(self.schema.dimensions[dim].one_of or ())
        if given == expected:
            return
        labels = [label for label in given if label is not None]
        repeated = [label for label in dict.fromkeys(labels) if labels.count(label) > 1]
        missing = [label for label in expected if label not in labels]
        extra = [label for label in dict.fromkeys(labels) if label not in expected]
        problems = {
            "holds NULL": None in given,
            f"repeats {repeated}": repeated,
            f"lacks {missing}": missing,
            f"adds {extra}": extra,
        }
        found = [problem for problem, hit in problems.items() if hit]
        difference = " and ".join(found) or f"holds the labels in the order {given}"
        msg = (
            f"the source's axis of {dim!r} {difference}, but {dim!r} lists its "
            f"labels with `one_of`, {expected}, so its axis is the schema's "
            f"list and is written only as it stands "
            f"(https://energy-models.github.io/datarecord/reference/data-model/#a-dimension-with-one_of)"
        )
        raise ValueError(msg)

    def axis(self, dim: str) -> DuckDBPyRelation | None:
        """`dims[dim]` with `properties[dim]` joined on the label, in `dims[dim]`'s row order."""
        axis = self._read(self._dims, dim)
        if axis is None or dim not in self._properties:
            return axis
        props = self._read(self._properties, dim)
        if props is None:
            return axis
        values = [c for c in props.columns if c not in axis.columns]
        return _joined_by_label(axis, props, dim, values, self._con)

    def attributes(self) -> set[str]:
        return set(self._attributes)

    def attribute(self, name: str) -> DuckDBPyRelation | None:
        return self._read(self._attributes, name)
