<!--
SPDX-FileCopyrightText: datarecord contributors

SPDX-License-Identifier: CC-BY-4.0
-->

# DEP 44: an axis with no label is one coordinate

| DEP     | 44                                      |
| ------- | --------------------------------------- |
| Title   | an axis with no label is one coordinate |
| Author  | Fabian Hofmann                          |
| Status  | Draft (2026-12-11)                      |
| Created | 2026-12-10                              |

## Abstract

A NULL in a dimension's column means every label of the dimension. On an axis with no label, that is no coordinate at all, so a reader that passes the empty axis to `settle` gets no row. This DEP makes a NULL on an axis with no label the one coordinate of that dimension. A new function, `labels_of(record, *dims)`, builds the `labels` of `settle` from a record's axes and leaves out an axis with no label. `settle` keeps a dimension left out of `labels` as written, so the row stays, NULL there.

## Motivation

A schema declares the dimensions of every record a tool writes, and some of those records hold no label of one of them. The PyPSA tool declares `scenario`, and most of its attributes are over it. A network without scenarios writes no `scenario` label, and every attribute row leaves `scenario` NULL. A reader that settles those rows over the record's axes gets no rows ([#202](https://github.com/energy-models/datarecord/issues/202)):

```python
labels = {d: record.dimensions[d] for d in ("scenario", "entity")}
settle(record.attributes["p_nom"], labels, record.flags()["p_nom"]).fetchall()
```

```text
[]
```

The tool's own build reads the record only because it leaves `scenario` out of `labels` when the network has no scenarios. Every other reader has to know which dimensions a record may leave without labels and repeat that check, or it reads empty tables. A single-period network's `period` is the same case.

## Specification

The broadcast rule: a NULL in a dimension's column means every label of its dimension. Where the axis holds no label, a NULL is the one coordinate of the dimension, and the record does not vary along it.

`labels_of(record, *dims) -> dict[str, DuckDBPyRelation]` maps each of `dims`, or every dimension of `record` where none is named, to its axis, `record.dimensions[d]`. It leaves out a dimension whose axis holds no label. It raises `KeyError` for a dimension the record holds no axis of.

`settle`, its cases, `select`, the format on disk, the schema, the fold and `WorkingRecord` do not change.

## Rationale

A declared dimension with no label is how a schema shared by many records says that one record does not vary along it. The PyPSA tool cannot drop `scenario` from the schema of a network without scenarios, because a later layer may add scenarios to the same record. The only other way to keep its rows readable is a placeholder label, which the rejected ideas cover.

The rule lives where the axis is known. `settle` sees the labels a caller passes, not the axis they come from. A caller that passes a subset, such as the generators of a record or the tuples a selection keeps, cannot be told apart from one that passes an empty axis. So `settle` cannot apply the rule, and `labels_of`, which reads the axis itself, can. A subset that holds no label still drops its rows, as before.

The function makes the check once. A reader calls `labels_of` instead of collecting `record.dimensions` by hand, and it never needs to know which dimensions a record may leave without labels.

The rule removes a disagreement inside datarecord. A `WorkingRecord` edit that touches one snapshot of a series carries the rest of the series along a dimension the base holds no label of, as one coordinate. A reader that settles over every axis drops the same rows. With `labels_of`, editing and reading agree.

What it costs:

- A reader that builds `labels` by hand from `record.dimensions` still gets no rows on an empty axis. The reference names `labels_of` beside `settle` so that readers find it.
- `labels_of` fetches one row of each axis it is asked for when called, to see whether the axis holds a label. The relations it returns stay lazy.
- A layer that removes every label of a dimension brings that dimension's NULL rows back as values at its one coordinate. Before, they vanished with the last label.

## Usage

The motivating read returns the row, NULL on `scenario`:

```python
from datarecord import labels_of, settle

settle(
    record.attributes["p_nom"], labels_of(record), record.flags()["p_nom"]
).fetchall()
```

```text
[(None, 'g', 'p_nom', None, 10.0)]
```

`labels_of(record, "scenario", "entity")` gives the same row, settled over those two axes only.

## Implementation notes

1. `labels_of` sits beside `settle` in `datarecord.settle` and is exported from `datarecord`.
2. The broadcast rule on the data model page states the empty axis, and `settle` on the record page names `labels_of`.
3. A test settles `p_nom` of a network without scenarios over `labels_of(record)` and finds each generator's value.

The checks: the test suite passes, and the read of #202 returns the generator's row.

## Rejected ideas

- `settle` keeps a NULL row on a dimension whose labels passed hold none, the first draft of this DEP. It gives an empty subset a value: over the generators of a record with none, `settle` returned the NULL row of `p_max_pu`, and `select(entity="g1", bus="b2")` returned an efficiency for a tuple the record does not hold. It also changes the settle cases, so every port of `settle` would change too.
- `settle` takes the dimensions whose axes are empty as one more argument. Leaving a dimension out of `labels` already says the same.
- Every reader leaves a dimension with an empty axis out of `labels` itself, the first way out named in #202. Each reader repeats the check, and `labels_of` makes it once.
- The writer writes a placeholder label, such as one scenario `base` of weight 1. The name becomes reserved, a network with one scenario named `base` reads back without scenarios, and a `WorkingRecord.set` that leaves the dimension NULL over a labelled axis drops the rest of a series ([#76](https://github.com/energy-models/datarecord/issues/76)).
- A schema key that marks a dimension as absent from a record. A schema is shared by the records a tool writes, and whether one of them holds labels is data, not a declaration.
- Refusing a row NULL on an axis with no label at write. The PyPSA tool writes such rows for every network without scenarios.

## Open issues

- Should a layer that removes every label of a dimension also drop the rows NULL there?
- A reader that counts coordinates as the product of the axes finds none along an empty axis. It has to count an empty axis as one NULL coordinate too, and the reference does not say so yet for defaults.
