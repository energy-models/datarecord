<!--
SPDX-FileCopyrightText: datarecord contributors

SPDX-License-Identifier: CC-BY-4.0
-->

# DEP 42: `partial` may name a field of a multi-dimension

| DEP      | 42                                                                                          |
| -------- | ------------------------------------------------------------------------------------------- |
| Title    | `partial` may name a field of a multi-dimension                                             |
| Author   | Jonas Hörsch                                                                                |
| Status   | Draft (2026-12-09)                                                                          |
| Requires | [DEP 21](dep-0021-the-owner-map-holds-keys-as-written.md), [DEP 23](dep-0023-multi-dims.md) |
| Created  | 2026-12-09                                                                                  |

## Abstract

`partial` accepts a field of a multi-dimension, spelt `subject.name` as in `snapshot.period`. The owner map's index then has the multi-dimension's struct narrowed to the fields in `partial`, so a layer restates a series whole only within each period it touches. The PyPSA tool declares `snapshot.period` for a multi-period record, and a results layer of one period's solve writes that period alone.

## Motivation

A myopic workflow solves one investment period at a time. It selects `record.select(period=2030)`, builds and solves the network, and commits `to_datarecord(n, con, results_only=True, base=view)` as a child. `snapshot` is outside `partial`, so a layer restates each series it touches whole, every period included. The results writer therefore fills each other period with `base`'s values ([issue #218](https://github.com/energy-models/datarecord/issues/218)). In a chain of P solves, the k-th layer restates the k − 1 periods solved before it, so the chain writes about P²/2 periods of series where P would do.

`snapshot` whole cannot go in `partial`, because PyPSA cannot take half a series. `period` in `partial` does not help either, because the owner map's index is `attribute.dims ∩ partial`, and a series is over `snapshot`, not `period`.

## Specification

### The schema

- An entry of `partial` is a dimension, or a field of a multi-dimension spelt `subject.name` with the field's own name: `snapshot.period`, `corridor.from`.
- datarecord refuses a field entry whose subject is no multi-dimension or whose name is no field of it. It also refuses a field entry beside its multi-dimension, and entries that list every field of one.
- The multi-dimension itself stays outside `partial`, so its properties cannot categorise.
- `compatible_with` accepts a field added to `partial`, or replaced by its multi-dimension. It refuses a field removed, or a multi-dimension replaced by its fields.
- `select` drops each field entry whose field draws on a dimension it squeezes. `lift` puts the squeezed label back, so a written row sets the field again.

### The owner map

A multi-dimension with a field in `partial` is one column of the owner map's index: its struct, narrowed to the fields in `partial` (the narrowed struct). A map row's narrowed struct is its rows' tuple with only those fields, such as `{period: 2030}`. A row that leaves the multi-dimension NULL has a NULL narrowed struct, which covers every tuple. A tuple is whole or NULL, so a row sets the narrowed struct exactly where it sets the multi-dimension.

The fold runs its three steps unchanged, with the narrowed struct as one more index column, and sets, covers and crosses apply to it as to a dimension.

- Within a map row whose narrowed struct is a label, every row sets the multi-dimension. The fold's refusal of a NULL along a dimension outside `partial` therefore never applies along it.
- A layer row that leaves `snapshot` NULL over a parent's per-period rows is a map row with NULL there. The parent's rows stay, as the more specific.
- Step 1 drops each parent map row whose narrowed struct contains a removed label, such as a removed period. A removed tuple whose period stays is dropped at read, as now.
- Where a child adds a field to `partial`, the fold splits each parent map row that sets the multi-dimension by the field's values its layer wrote, as for a dimension added to `partial`.
- `flags` is unchanged.

The owner map files under a layer and under `resolved/` have the narrowed struct as the multi-dimension's column.

### Edits

A `set` restates a map row's other values within its narrowed label alone. `set("p_max_pu", series, entity="gas")` with a series over some timesteps of 2030 also stages gas's other 2030 timesteps, and leaves 2040 to the parent. `set` still writes a staged row that leaves `snapshot` NULL along the base's snapshot labels, now as one map row per period.

### The PyPSA tool

- The schema's `partial` adds `snapshot.period` where `snapshot` is over `(period, timestep)`.
- `_unsupported_partial` refuses `snapshot` and `snapshot.timestep`, and accepts `snapshot.period`.
- With `results_only=True`, `base`'s values fill a series only at the snapshots of the network's periods that the network lacks. A network of one whole period writes that period alone.
- `build` settles `snapshot` for an entity whose rows set it in one period and leave it NULL in another, so PyPSA gets a whole series.

## Rationale

`partial` names a field, not the dimension it draws on. Two fields may draw on one dimension, as `from` and `to` of a corridor do, so `bus` in `partial` could not say which one indexes. Naming the dimension would also change existing schemas: the PyPSA schema has `entity` and `port` in `partial`, and `connection` draws on both.

A narrowed struct keeps one column per multi-dimension, and the flags keep their field per dimension. The multi-dimension whole is the case where every field is in `partial`, so widening from `snapshot.period` to `snapshot` adds fields to one column.

A myopic workflow solves a period alone, and a single-period network takes that period's whole series. So the reason `snapshot` stays outside `partial` holds within each period. Across periods, a read may return an entity's series from two layers, or a series in one period and a constant in another. `build` settles the second case.

The cost falls on reads of attributes over `snapshot`:

- The owner map has a row per entity and period for each series attribute, P times as many.
- Each such read joins on one more index column, a struct. A read of an attribute over no `snapshot` has no such column.
- The fold lists, per row, the patterns of rows that may cross it, up to `2^k` for `k` index columns. The extra column doubles that list.
- The first fold after a child adds the field reads each ancestor's series files once, to split their map rows.

A record without the field pays nothing, and a child may add it, as the change is compatible.

## Usage

```python
view = inputs.record.select(period=2030)
net = PyPSA.build(view)
net.optimize()
results = PyPSA.to_datarecord(net, ws.con, results_only=True, base=view)
solved = store.commit(results, parent=inputs)
```

With `snapshot.period` in `partial`, the results layer has `p` at the snapshots of 2030 alone, and a read of `solved` returns 2040's `p` from `inputs`. A hand-written schema declares `partial={"entity", "snapshot.period"}`.

## Implementation notes

1. `Schema`: validate field entries, extend `compatible_with`, and keep the owner map's index apart from the dimensions in `partial`.
2. The fold and the read: narrow each row's struct where the map is built and where a raw row joins its map row.
3. Removal: match a removed label against the narrowed struct in step 1.
4. `WorkingRecord`: scope `_complete_outside_partial` and `_spread` by the narrowed struct.
5. `select`: drop a field entry with its squeezed dimension.
6. The PyPSA tool: declare `snapshot.period`, narrow `_elsewhere` to the network's periods, and settle mixed series in `build`.

The checks:

- A results layer of one period over a multi-period record has no row at another period, and a read of its revision returns the rows it returns today.
- On a multi-period record the size of PyPSA-Eur, with and without `snapshot.period`: the time of a cold fold and of a read of `p_max_pu` and `p`, and the size of a materialised owner map. The PR states the numbers and the record.

## Rejected ideas

- `snapshot` whole in `partial`. A layer could patch one snapshot, which PyPSA cannot take, and the owner map would have a row per snapshot.
- A dimension in `partial` that also applies to each field drawing on it. Two fields on one dimension make it ambiguous, and it changes the index of existing schemas.
- `partial` per attribute. The owner map's index would vary per attribute, where the fold needs one fixed index ([open questions](../../about/open-questions.md#should-partial-ever-be-per-attribute)).
- One attribute or record per period. An attribute's name would contain a label, and a collection cannot build one network over several periods.
- Leaving it as it is. The results writer follows the documented rule, and each per-period layer grows with the periods solved before it.

## Open issues

- Whether the PyPSA tool declares `snapshot.period` by default, or a user adds it in a child, depends on the measurement.
- If [DEP 41](https://github.com/energy-models/datarecord/pull/171) lands, an attribute over `period` alone sits beside series over `snapshot`. How its index column relates to the narrowed struct is open.
- A property of a multi-dimension with only a field in `partial` cannot categorise. No use for one is known.
