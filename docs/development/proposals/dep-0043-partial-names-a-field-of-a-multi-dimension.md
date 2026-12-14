<!--
SPDX-FileCopyrightText: datarecord contributors

SPDX-License-Identifier: CC-BY-4.0
-->

# DEP 43: `partial` applies through a field of a multi-dimension

| DEP      | 43                                                                                                     |
| -------- | ------------------------------------------------------------------------------------------------------ |
| Title    | `partial` applies through a field of a multi-dimension                                                 |
| Author   | Bryn Pickering                                                                                         |
| Status   | Implemented (2026-12-14)                                                                               |
| Requires | [DEP 23](dep-0023-multi-dims.md), [DEP 26](dep-0026-the-fold-reads-each-layer-under-its-own-schema.md) |
| Created  | 2026-12-09                                                                                             |
| Version  | v0.1.0a4                                                                                               |

The design landed in [`partial`](../../reference/layers.md#a-field-of-a-multi-dimension) and [the fold](../../reference/resolution.md#the-owner-map). Where they and this DEP differ, follow those pages.

## Abstract

A dimension in `partial` that is a plain field of a multi-dimension outside `partial` also sets the ownership of the attributes over that multi-dimension. With `period` in `partial`, a layer owns `p` over `snapshot` per period, so a layer that writes 2050 holds 2050's series alone and a read takes the other periods from the layers below. No schema key is added.

## Motivation

A layer restates an attribute's whole extent along every dimension of the attribute outside the owner map's index:

```text
index(attribute) = (attribute.dims ∩ partial, attribute)
```

`snapshot` is the multi-dimension over `(period, timestep)`, so `period` is never in the `dims` of `p` and `period` in `partial` does not apply to `p`. A myopic or rolling horizon workflow re-solves one investment period at a time, and each layer it writes restates every other period's series from the layer below.

On a Croatia and Slovenia model at hourly resolution, Manta runs a perfect foresight capacity expansion over 2030, 2040 and 2050, then a rolling horizon dispatch of 2050. The dispatch layer's `p.parquet` has 35.7 million rows. Of these, 23.5 million are the 2030 and 2040 rows of the expansion layer, unchanged. The store holding both layers is 389 MB.

This DEP answers an [open question](../../about/open-questions.md).

## Specification

A field is **plain** when it is named for the dimension it draws on, as `period` of `snapshot`, and **aliased** otherwise, as `bus0` of `branch` over `{bus0: bus, bus1: bus}`.

An attribute is owned per each dimension `d` in `partial` for which one of these holds:

- `d` is in the attribute's `dims`.
- `d` is a plain field of a multi-dimension `m` outside `partial` in the attribute's `dims`.

The owner map's index for the attribute is those dimensions plus `attribute`. A map row's value at `d` is the row's `d` column in the first case and `m`'s field `d` in the second.

- A row that leaves `m` NULL leaves the field NULL, so the row covers every label of `d` (the broadcast rule).
- With `m` in `partial`, the attribute is owned per whole tuple of `m`, as today, and `m`'s fields add nothing.
- datarecord refuses two multi-dimensions in the attribute's `dims` with the plain field `d`, as no one field sets the label of `d` a row covers.
- A `WorkingRecord` edit restates the dimensions outside the index only within the labels of `d` it touches.
- Where a layer adds `d` to `partial` over a parent whose schema lacks it, the fold splits each parent map row that sets `m` by the labels of `d` that its layer wrote in `m`.

The format on disk does not change. A layer's `owner_map_rows.parquet` keeps one shape per attribute, and the shape now includes the dimensions the attribute is owned per through a field.

## Rationale

A dimension in `partial` already means that a layer overrides one value per label along it. This DEP makes that hold for every attribute that has a label of the dimension, whether in its own column or in a plain field.

The rule applies to every multi-dimension, not to `snapshot` alone. With `entity` in `partial` and `connection` over `(entity, bus)` outside it, `efficiency` over `connection` is now owned per entity. A layer that changes one connection then restates that entity's connections, where today it restates every entity's.

What it costs:

- The owner map grows by one row per label of `d` that a layer writes. For `period` that is 3 per entity and attribute on the model above.
- A read joins on one more column. Two benchmarks compared a prototype with `main`, two runs each, and read the same values on both:

  | Benchmark                                                                               | Layer written on `main` | On the prototype |
  | --------------------------------------------------------------------------------------- | ----------------------- | ---------------- |
  | 400 entities over 3 periods of 8,760 snapshots; the second layer re-solves 2050         | 10.5 million rows       | 3.5 million rows |
  | 4,000 entities with 3 ports over 100 timesteps; the second layer changes one connection | 1.2 million rows        | 300 rows         |

  In the second benchmark, a read of all of `p` took 4.3 to 5.2 s on the prototype against 3.5 to 4.5 s on `main`.

- It breaks a store whose schema has a plain field in `partial` and its multi-dimension outside it, such as `entity` in `partial` with `connection` outside it. The manifest check refuses a layer committed under the old rule, because its `owner_map_rows.parquet` shape lacks `entity`. A PyPSA store is not affected, because the PyPSA tool's schema has `connection` in `partial` and no field of `snapshot` in it. Every revision of the store above reads the same rows under the prototype as under `main`.

## Usage

The schema lists `period` in `partial`. Nothing else changes:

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

An expansion layer sets `p` at 2030 and 2050. A dispatch layer over it sets 2050 alone:

```python
w = WorkingRecord(expansion.record)
w.set(
    "p",
    pd.DataFrame(
        {
            "entity": "gas",
            "snapshot": [
                {"period": 2050, "timestep": 0},
                {"period": 2050, "timestep": 1},
            ],
            "value": [35.0, 45.0],
        }
    ),
)
dispatch = store.commit(w)
```

The dispatch layer's `p.parquet` holds the two 2050 rows. Today it also holds the two 2030 rows, copied from the expansion layer. The read of `p` at `dispatch` is the same in both cases:

```text
  entity                         snapshot  value
0    gas  {'period': 2030, 'timestep': 0}   10.0
1    gas  {'period': 2030, 'timestep': 1}   20.0
2    gas  {'period': 2050, 'timestep': 0}   35.0
3    gas  {'period': 2050, 'timestep': 1}   45.0
```

## Implementation notes

1. `Schema` gains a helper that maps each dimension of the owner map's index to the column or field an attribute's rows hold it in. `owned_per` and the refusal above use it.
2. `owner_map_rows` reads the field into the map row and adds it to the attribute's shape. The manifest check reads the same shape.
3. The read plan adds the field to the attribute's rows before the join to the owner map.
4. `WorkingRecord` restates the dimensions outside the index within the labels of the field it touches.
5. The fold over a wider schema splits a parent's map rows by the field, keyed under the parent's schema.
6. The reference pages `layers.md`, `resolution.md`, `data-model.md`, `schema.md` and `format.md` change, and the open question is removed.
7. The PyPSA tool lists `period` in `partial`. A results layer over `base` holds the network's periods alone. `build` fills a series from the component's static value at the snapshots no row sets, since one period's series and another period's static value may now come from different layers.

A prototype of steps 1 to 5 changes six source files, and the test files of those modules pass.

## Rejected ideas

- `snapshot` in `partial`. It adds an owner-map row per snapshot, 26,280 on the model above where `period` adds 3.
- A schema key naming the fields that set ownership, such as `"snapshot.period"`. It adds syntax and validation for a rule that holds for every multi-dimension.
- A fallback that reads a layer committed under the old rule as owning every label of a dimension it is now owned per through a field. It keeps code for schemas no PyPSA store uses, and datarecord is before 1.0.
- A filter on each layer's rows to the range of labels of the field that the layer owns. With DuckDB 2.0.1 on a parent of 10 million rows and a child of 5 million in local files, the filter saved about 15% of the read time only where a layer's file is sorted by period, reading 41 of 82 row groups. On a file as datarecord writes it, the read took 98 ms with the filter and 95 ms without. For a dimension with `one_of` the filter needs a cast, which doubled the read time to 165 ms against 79 ms.
- A layer drops the rows equal to its parent's. The restating comes from the rule for `partial`, and an equal value is not a value the layer did not write.

## Open issues

- A hand-written layer that writes one snapshot of a period drops that period's other snapshots without an error. A layer written today that writes one snapshot drops all other snapshots in the same way.
