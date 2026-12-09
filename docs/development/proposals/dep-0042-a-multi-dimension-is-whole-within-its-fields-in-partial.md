<!--
SPDX-FileCopyrightText: datarecord contributors

SPDX-License-Identifier: CC-BY-4.0
-->

# DEP 42: a multi-dimension is whole within its fields named in `partial`

| DEP      | 42                                                                                          |
| -------- | ------------------------------------------------------------------------------------------- |
| Title    | a multi-dimension is whole within its fields named in `partial`                             |
| Author   | Jonas Hörsch                                                                                |
| Status   | Draft (2026-12-09)                                                                          |
| Requires | [DEP 21](dep-0021-the-owner-map-holds-keys-as-written.md), [DEP 23](dep-0023-multi-dims.md) |
| Created  | 2026-12-09                                                                                  |

## Abstract

A layer restates a multi-dimension outside `partial` whole within each label of a field named exactly like a dimension in `partial` that it draws on (a field named in `partial`). With `period` in `partial`, a series over `snapshot`, the multi-dimension over `(period, timestep)`, is whole within each period. A tuple may then set its fields named in `partial` and leave the others NULL, so `{period: 2040, timestep: NULL}` means every timestep of 2040.

## Motivation

A myopic workflow solves one investment period at a time. It selects `record.select(period=2030)`, solves the network, and commits `to_datarecord(n, con, results_only=True, base=view)` as a child. `snapshot` is outside `partial`, so a layer restates each series it touches whole, and the results writer fills the other periods with `base`'s values ([issue #218](https://github.com/energy-models/datarecord/issues/218)). In a chain of P solves, the k-th layer restates the k − 1 periods solved before it.

`period` in `partial` does not help today, because the owner map's index is `attribute.dims ∩ partial`, and a series is over `snapshot`, not `period`.

## Specification

### The schema

- `partial` lists dimensions, as now. No new key or spelling.
- A field of a multi-dimension outside `partial` is named in `partial` where it has the name of a dimension in `partial` and draws on it, as `period: period` does. A field `from_period: period` is not. `Schema` derives these fields per multi-dimension.
- datarecord refuses an attribute over both `period` and a multi-dimension with a field `period`, since its `period` and `snapshot.period` may disagree in the owner map. `Schema`'s check on an attribute's `dims` already refuses it.

Adding `period` to `partial` changes how every series over `snapshot` is restated, so a schema that already has it reads its layers differently. Attributes over `period` alone become per-period patchable too.

### Tuples

A tuple of a multi-dimension outside `partial` is whole, NULL, or sets every field named in `partial` and leaves the others NULL. The broadcast rule applies per field: `{period: 2040, timestep: NULL}` covers every tuple of 2040, and a whole tuple is more specific. The writer refuses any other partly NULL tuple.

### The owner map

Its index stays the dimensions in `partial` with `attribute`. A map row of an attribute over `snapshot` takes its `period` from `snapshot.period`, NULL where the tuple is NULL. `varies` and `broadcast` of `period` follow it. The fold's three steps are unchanged.

- The fold refuses a layer that leaves `snapshot` NULL over a parent row that sets `period`, as it refuses a NULL along a dimension outside `partial` today. A constant over a parent's per-period series is written once per period as `{p, NULL}`, so the deeper layer's value applies.
- A crossing that leaves `snapshot` NULL on one side is filled at the field. Over a parent's `(gas, NULL)` series in 2030, a child's constant `(gas, high)` is written at `(gas, high, {2030, NULL})`.
- Step 1 drops each parent map row whose `period` is a removed period. A removed tuple whose period stays is dropped at read, as now.
- A materialised map, or one folded under a schema without `period` in `partial`, has `period` NULL on series rows, which covers every period. The fold splits each such row that varies along `snapshot` by the periods its layer wrote, as for any dimension added to `partial`.

### Edits

`set` restates a map row within its period alone. `set("p_max_pu", series, entity="gas")` over some timesteps of 2030 stages gas's other 2030 timesteps and leaves 2040 to the parent. A constant over a base series is staged once per period the base sets, as `{p, NULL}`. Where the base has no series, `set` stages one NULL tuple.

The fold refuses a layer written otherwise that leaves `snapshot` NULL over a parent's per-period rows. Today, `to_datarecord(n, con, base=...)` writes one row with `snapshot` NULL for a series the network makes static. With `period` in `partial` it writes the constant once per period as `{p, NULL}`.

### The PyPSA tool

- The schema's `partial` adds `period` for a multi-period record. `_unsupported_partial` still refuses `snapshot`.
- With `results_only=True`, `base`'s values fill a series only at the snapshots of the network's periods that the network lacks.
- `build` expands `{p, NULL}` over the timesteps of `p`, as the broadcast rule does along `scenario`. A period that no row covers takes the entity's static value, the default unless a row with `snapshot` NULL sets one.

## Rationale

The rule follows the dimension, so `partial` keeps one meaning: a layer overrides one value per label of `period`, whether the attribute is over `period` or over a multi-dimension that draws on it. The owner map keeps its index, and a field adds no column.

A partly NULL tuple lets the period rule keep the broadcast rule along `timestep`. Without it, a constant over a parent's series would either be written per timestep or leave the parent's older series in force where the child's constant was meant.

`snapshot` stays outside `partial` for two reasons, which [layers](../../about/layers.md#why-partial-sits-on-the-axis) gives on landing as "a series is whole within each label of its fields named in `partial`". The owner map contains map rows as written, so a full series would write one map row per snapshot, and every read joins that map. In a benchmark of 4 periods, 730 timesteps and 100 entities, `p` has 100 map rows today, 400 with `period` and about 292,000 with `snapshot`. Under the period rule each period's series also comes from one layer, which is one solve. Per snapshot, a results layer missing hours would leave an older solve's values there without notice.

The costs:

- The owner map has P times as many rows for each series attribute.
- `_choices` ranges over `2^len(partial)` patterns for every shape, which one more dimension doubles.
- A read of a series plans one more `_joined` branch, for rows that leave `period` NULL.

## Usage

```python
view = inputs.record.select(period=2030)
net = PyPSA.build(view)
net.optimize()
results = PyPSA.to_datarecord(net, ws.con, results_only=True, base=view)
solved = store.commit(results, parent=inputs)
```

## Implementation notes

1. `Schema`: derive per multi-dimension outside `partial` its fields named in `partial`. `_refuse_unfilled`, `_outside`, `_outside_partial` and `_complete_outside_partial` read it.
2. The fold and the read: take `period` from `snapshot.period` where the map is built and where a raw row joins its map row. `firsts` in the read plan picks the first field named in `partial`, not the first field, so `_label_of` tests a column that parquet keeps a null count of.
3. The third state of a tuple: the writer's tuple check and its check of rows at one coordinate, `broadcast` flags, `settle` and `build`, `select` with a `snapshot` or `timestep` filter, and the field handling of `WorkingRecord` (`set`, `add` and their staging).
4. The PyPSA tool: add `period`, narrow `_elsewhere` to the network's periods, write `{p, NULL}` in a change-only export.
5. Tests: a multi-dimension with two of three fields named in `partial`, a field `from_period: period` that stays whole, the refusal of an attribute over `period` and `snapshot`, and the cases in `tests/test_owner_map.py` that put `period` in `partial` beside a series.

The checks:

- A results layer of one period has no row at another period, and the settled values of its revision equal today's at every coordinate.
- On a record with `{p, NULL}` rows, a read filtered on `period` still prunes row groups.
- On a multi-period record the size of PyPSA-Eur, with and without `period` in `partial`: bytes written and read time over a chain of P per-period layers, the time to plan a read, and a read of a static attribute as a control.

## Rejected ideas

- `snapshot` whole in `partial`, for the cost and the mixed solves given above.
- A field named in `partial`, as `snapshot.period`. It adds a spelling and a struct column to the index for what the dimension already says.
- Series over the flat dimensions `period` and `timestep`, with `period` in `partial`. Periods may have different timesteps, which a product of two axes cannot state, and a snapshot's properties need a tuple.
- `partial` per attribute. The owner map's index would vary per attribute, where the fold needs one fixed index ([open questions](../../about/open-questions.md#should-partial-ever-be-per-attribute)).
- Leaving it as it is. The results writer follows the documented rule, and each per-period layer grows with the periods solved before it.

## Open issues

- If [DEP 41](https://github.com/energy-models/datarecord/pull/171) lands, an attribute over `period` alone and a series over `snapshot` share the `period` column. Whether DEP 41's broadcast and this rule agree is open.
