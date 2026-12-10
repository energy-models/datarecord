<!--
SPDX-FileCopyrightText: datarecord contributors

SPDX-License-Identifier: CC-BY-4.0
-->

# Layers

This page describes revisions, the tree they form, `partial` and what a layer may contain. It also describes how a layer removes a label and how a commit fills the property columns a layer omits.
How datarecord reads the layers of a revision as one record is on [the resolution page](resolution.md).

## Revisions

The data one revision adds on top of its parent (a layer) is a directory under `layers/<id>/` of a [store](store.md), written once.
The id of one layer, whose manifest lists its parent, is a revision, which you hold as a `Revision`.
A revision with no parent is a root, and a revision exists from the moment the store writes its manifest.

```python
root = store.commit(source, parent=None)
w = WorkingRecord(root.record)
w.set("p_nom", 60.0, entity="gas")
child = store.commit(w)
child.parent == root.id  # True
child.ancestry()  # [root.id, child.id]
```

`ancestry()` lists the ids from the root to the revision, root first, which is the order in which the fold reads their layers.

| Member          | Is                                                                                  |
| --------------- | ----------------------------------------------------------------------------------- |
| `id`            | the layer's UUID                                                                    |
| `store`         | the `Store` that contains the layer                                                 |
| `manifest`      | the layer's [`Manifest`](format.md#manifestjson): id, parent, schema, files, `meta` |
| `parent`        | the parent's id, `None` for a root                                                  |
| `meta`          | the revision's own `meta`, which a child does not inherit                           |
| `record`        | the revision as a [`Record`](record.md): its layer folded over its ancestors'       |
| `ancestry()`    | the ids from the root to this revision                                              |
| `materialise()` | writes the revision's fold under `resolved/`                                        |

!!! info "See also"

    [The store page](store.md) describes claims, commits and serialising a revision.
    [Branch and materialise](../howto/branch-and-materialise.md) shows the calls in use.

## The tree

Revisions form a tree.
Revisions that share one parent are branches, each with its own layer over the same ancestry.
A branch never reads a sibling's layer.

Each manifest lists its parent, so datarecord resolves a revision id to its ancestry from the store's location alone.

## Write-once

A layer's data is written once.
`Claim.commit`, which `Store.commit` wraps, writes the layer's files and then its manifest, create-only.
After that, datarecord writes into the layer directory only under `resolved/`, when you materialise the revision.
A read gives the same answers with or without those files.

A read opens exactly the files the manifest lists, and ignores any other file in the directory.

!!! info "See also"

    [Layers and `partial`](../about/layers.md) argues for write-once layers.
    [The format page](format.md) lists the files of a layer.

## `partial`

`partial` is the set of dimensions, declared as `Schema.partial`, along which a layer overrides one value per label.
Along any other dimension, a layer restates the whole extent of each map row it touches.
The owner map assigns an attribute's values to a layer per map row. Its index is each dimension in `partial` that is in the attribute's `dims`, or that is a plain field of a multi-dimension outside `partial` in its `dims` ([a field of a multi-dimension](#a-field-of-a-multi-dimension)), with the attribute's name:

```text
index(attribute) = ((attribute.dims ∪ plain fields of its multi-dimensions outside partial) ∩ partial, attribute)
```

`Schema.owned_per(attribute)` returns those dimensions.

With `partial = {"entity"}`, `p_max_pu` over `entity` and `snapshot` has a map row per entity. The owner map assigns the snapshot series of each entity whole to one layer:

<figure class="diagram">
--8<-- "docs/static/layers-partial.svg"
</figure>

The child changes wind at snapshot 1 and so writes wind's whole series.
The read takes gas from the root, since the child writes no gas row, and wind from the child.
A [`WorkingRecord`](editing.md) stages the rest of the series for you: `set("p_max_pu", 0.9, entity="wind", snapshot=1)` also stages wind's row at snapshot 0.

- A multi-dimension in `partial` is in the index as its struct column, so a layer overrides one tuple's value. With `entity` in `partial` and `connection` outside it, a layer that changes one connection's `efficiency` restates that entity's connections.
- The owner map assigns a curve whole to one layer, because `breakpoint` is not in the index.
- `partial` applies to attribute values alone. A layer that changes an axis restates the whole axis, whatever `partial` contains ([removing labels](#removing-labels)).
- Only a property of a dimension in `partial` can be categorising ([the data model](data-model.md)).
- The fold reads each layer under the schema in its own manifest, so a child may add a dimension to `partial` ([a wider schema](resolution.md#a-wider-schema)).

Under the PyPSA schema's `partial`, a layer overrides one bus's `v_nom` and restates every carrier's `co2_emissions`, because `carrier` is not in `partial`.

### A field of a multi-dimension

A field of a multi-dimension is **plain** when it has the name of the dimension it draws on, and **aliased** otherwise.
A dimension in `partial` that is a plain field of a multi-dimension outside `partial` is in the index of each attribute over that multi-dimension.
The map row's label is the label of that field.
Here `snapshot` is over `period` and `timestep`, and `p` is over `entity` and `snapshot`:

```python
schema = Schema(
    dimensions={
        "entity": Dimension(dtype="str"),
        "period": Dimension(dtype="int"),
        "timestep": Dimension(dtype="int"),
        "snapshot": Dimension(over=["period", "timestep"]),
    },
    attributes={"p": AttributeSpec(dtype="float", dims={"entity", "snapshot"})},
    partial={"entity", "period"},
)
print(sorted(schema.owned_per("p")))
```

```text
['entity', 'period']
```

A layer owns `p` per entity and period, so a layer that re-solves 2050 writes 2050's series alone.
A read takes every other period from the layers below.
A [`WorkingRecord`](editing.md) edit at one snapshot of 2050 stages 2050's other snapshots as the record reads them, and stages no row of another period.

- A row that leaves the multi-dimension NULL leaves the field NULL, so the row covers every label of the dimension ([the broadcast rule](data-model.md)).
- The fields of a multi-dimension in `partial` add nothing, since its whole tuple is in the index.
- An aliased field adds nothing to the index. With `branch` over `{bus0: bus, bus1: bus}` and `partial = {"bus"}`, the schema builds and `s_nom` over `branch` is not owned per bus, so a layer that changes one branch's `s_nom` restates every branch's.
- datarecord refuses an attribute over two multi-dimensions that have the same plain field in `partial`, as no one field decides which label a row covers. List one of them in `partial`:

  ```text
  the multi-dimensions ['snapshot', 'horizon'] each have the plain field 'period', a dimension in `partial`, so a row over both has no one label of 'period' to be owned by; list one of them in `partial` (https://energy-models.github.io/datarecord/reference/layers/#partial)
  ```

!!! info "See also"

    [The schema page](schema.md) lists the `partial` key and what it accepts.
    [Layers and `partial`](../about/layers.md) argues for putting `partial` on the dimension.

## What a layer may contain

The writer checks each file of a layer against the schema in the layer's manifest, as it writes the file.
A refused layer stays pending, and no read opens it.

### Types

The writer casts each column to its declared dtype, from a wider type of the same kind or from a column of NULLs alone.
It refuses any other type, naming the attribute, property or dimension and its dtype.

### Attribute files

- The writer refuses an attribute that the schema does not declare.
- An attribute file has exactly a column per dimension of its attribute, then `attribute`, `breakpoint` and `value` ([the long schema](format.md#attributesattrparquet)). The writer refuses a file that lacks a dimension's column, or that has a column the attribute is not over.
- A multi-dimension's column is a struct with exactly its fields, and the writer refuses a tuple with some fields NULL and not all.
- The writer refuses two rows of one attribute at one coordinate that set the same dimensions. It also refuses two rows there where each row leaves NULL a dimension that the other row sets, unless a third row sets both.

### Axis files

A `dimensions/<dim>.parquet` file contains the whole axis at the new revision, in order, with each label's properties.
The writer refuses a file for an undeclared dimension or a [dimension with `one_of`](data-model.md), and a file with a label twice.
It refuses a column other than the dimension's column and the subject's declared properties.
It also refuses a file with its parent's labels in a different order from the parent's, and a new label may sit anywhere:

```text
ValueError: dimensions/entity.parquet puts entity 'wind' out of its parent's order; a restatement keeps the order of the labels its parent holds and places a new one anywhere (https://energy-models.github.io/datarecord/reference/data-model/#dimensions-and-labels)
```

### Labels

The labels and tuples in every row of a layer are on the layer's final axes.
The final axis of a dimension is the layer's own file, or else the parent's resolved axis.
The writer refuses an attribute row with a label or tuple outside the final axes.
It refuses a multi-dimension's tuple that contains a label outside its field's final axis the same way:

```text
ValueError: attributes/p_max_pu.parquet names 'entity' labels ['coal'], which the layer's dimensions/entity.parquet does not hold; add them there or drop those rows (https://energy-models.github.io/datarecord/reference/layers/)
```

### `LayerData`

`LayerData` is the protocol the writer reads: the rows of one layer, as pairs of an enumerator and a read.

```python
class LayerData(Protocol):
    @property
    def schema(self) -> Schema: ...
    def axes(self) -> set[str]: ...
    def axis(self, dim: str) -> DuckDBPyRelation | None: ...
    def attributes(self) -> set[str]: ...
    def attribute(self, name: str) -> DuckDBPyRelation | None: ...
```

`axis` returns the rows of one axis file, and `attribute` the long rows of one attribute file.
`Store.commit`, `Claim.commit` and `Workspace.write` also take a [`RecordLike`](record.md), such as a framework object that a [tool](tools.md) presents, and read its relations through these pairs.

!!! info "See also"

    [Store a record](../howto/store-a-record.md) shows a write from start to end.

## Removing labels

To remove a label is to restate its dimension's axis without it, which removes its values and the tuples that contain it.
`remove(dim, labels)` on a [`WorkingRecord`](editing.md) writes one layer that restates the axis without the labels, and every multi-dimension over `dim` without the tuples that contain them:

<figure class="diagram">
--8<-- "docs/static/layers-removal.svg"
</figure>

The child writes no `p_nom` file, and the read still has no `p_nom` row for coal.
A removal applies to every attribute.
On a dimension in `partial` the fold drops each parent row that has the label, and on any other dimension [the read drops it](resolution.md#labels-outside-the-index).
A row that leaves the dimension NULL stays, and applies to the labels that remain.

- A removed tuple takes its values. The labels in it keep their other rows, so removing `(gas, north)` leaves `gas`.
- `remove` refuses a dimension with `one_of`, whose axis is the schema's list.
- A sibling branch keeps a label that one branch removes.
- A label added again after its removal has none of the values it had below the removal. Every row that leaves its dimension NULL applies to it again, whichever layer wrote the row.

The writer refuses a layer that leaves a removed label in a reference.
A reference is a multi-dimension's tuple, or a property that [refers to a dimension](data-model.md).
The writer checks each subject whose rows contain a label the layer removes.
It also checks each property of a subject the layer restates against every label removed so far.
So where an ancestor left such a reference, the writer refuses the next layer that restates its subject.
`remove` refuses a label while a property has it as a value.

!!! info "See also"

    [Edit a record](../howto/edit-a-record.md) shows `add` and `remove`.
    [Layers and `partial`](../about/layers.md) argues for removal as restatement.

## Property columns a layer omits

When a layer writes an axis file without the column of a property its schema declares, the commit writes the parent's values into that column, by label.
Here the parent's `snapshot` axis has a property `agg_3h`, the three-hour block of each snapshot, and `source` declares it but restates the axis without its column:

```python
child = store.commit(source, parent=root)
```

<figure class="diagram">
--8<-- "docs/static/layers-keep-properties.svg"
</figure>

The child's axis file has the parent's `agg_3h` at snapshots 0 and 3, and NULL at snapshot 4, which the parent does not hold.
Snapshot 1 has no row, so its value goes with it.

- The source's schema still declares every property of the parent. A schema that omits one fails [`compatible_with`](schema.md#compatibility), and the commit refuses the layer.
- To set a property to NULL, a source writes its column with NULLs.
- The commit writes the parent's values in the layer's row order. A property the parent does not declare has no values to take, so its column stays out of the file and reads NULL.
- An axis the layer does not write has no file, and the fold reads the parent's axis, its properties included.
- The writer checks a taken value as it checks any column of the file. It refuses a property that refers to a dimension while its value is a label the layer removes, as in [removing labels](#removing-labels).
- A root has no parent, so its axis files are as the source writes them.

!!! info "See also"

    [The store page](store.md#a-revision-exists-only-by-its-manifest) lists the checks a commit makes before it writes data.
