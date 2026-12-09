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

A layer restates a multi-dimension outside `partial` whole within each label of a field named exactly like a dimension in `partial` that it draws on (a field named in `partial`). With `period` in `partial`, a series over `snapshot`, the multi-dimension over `(period, timestep)`, is whole within each period. A tuple may then leave the other fields NULL, so `{period: 2040, timestep: NULL}` means every timestep of 2040.

## Motivation

A myopic workflow solves one investment period at a time. It selects `record.select(period=2030)`, solves the network, and commits `to_datarecord(n, con, results_only=True, base=view)` as a child. `snapshot` is outside `partial`, so a layer restates each series it touches whole, and the results writer fills the other periods with `base`'s values ([issue #218](https://github.com/energy-models/datarecord/issues/218)). In a chain of P solves, the k-th layer restates the k − 1 periods solved before it.

`period` in `partial` does not help today: a series is over `snapshot`, and the owner map's index is `attribute.dims ∩ partial`.

## Specification

### The schema

- The rule holds for every multi-dimension outside `partial` and every dimension in it. A field `from_period: period` is not named in `partial`. `Schema` derives the fields named in `partial` per multi-dimension.
- A multi-dimension with every field named in `partial` behaves as if it were in `partial`.
- datarecord refuses an attribute over a dimension in `partial` and a multi-dimension with a field named like it, which `Schema`'s check on an attribute's `dims` already does. It also refuses an attribute over two multi-dimensions with a field named like one dimension in `partial`. Either attribute's owner map column would have two sources that may disagree.

This breaks existing schemas. `period` in `partial` changes how every series over `snapshot` is restated. `connection` over `(entity, bus)` outside `partial` becomes whole within each entity and bus in `partial`, where [layers](../../reference/layers.md#partial) has a layer restate every connection's value. PyPSA has `connection` in `partial` and is unaffected. Nothing in the code recognises a `resolved/` map written before this change, which is read wrongly until you materialise it again.

### Tuples

A tuple of a multi-dimension outside `partial` is whole, NULL, or sets every field named in `partial` and leaves the others NULL. The broadcast rule applies per field: `{2040, NULL}` covers every tuple of 2040, and a whole tuple is more specific. The writer refuses any other partly NULL tuple. `snapshot.period` is NULL exactly where the tuple is NULL.

A `{p, NULL}` row puts `period` in `varies` and `snapshot` in `broadcast`. `snapshot` is in `varies` only for a whole tuple.

### The owner map

Its index stays the dimensions in `partial` with `attribute`. A map row of an attribute over `snapshot` takes its `period` from `snapshot.period`. The fold's three steps are unchanged.

- The fold refuses a layer that leaves `snapshot` NULL over a parent row that sets `period`, as it refuses a NULL along a dimension outside `partial` today. A constant over a parent's per-period series is written once per period as `{p, NULL}`, so the deeper layer's value applies.
- A crossing that leaves `snapshot` NULL on one side is filled at the field. Over a parent's `(gas, NULL)` series in 2030, a child's constant `(gas, high)` is written at `(gas, high, {2030, NULL})`.
- Step 1 drops each parent map row whose `period` is a removed period. A removed tuple whose period stays is dropped at read, as now.
- A map folded under a schema without `period` in `partial` has `period` NULL on series rows. When a child adds it, the fold splits each such row that varies along `snapshot` by the periods its layer wrote.

### Edits

`set` restates a map row within its period alone. `set("p_max_pu", series, entity="gas")` over some timesteps of 2030 stages gas's other 2030 timesteps and leaves 2040 to the parent. A constant over a base series is staged as one NULL tuple and once as `{p, NULL}` per period the base sets, so it also replaces a NULL-snapshot constant of the base. Where the base has no series, `set` stages the NULL tuple alone.

Over a series the network makes static, `to_datarecord(n, con, base=...)` writes one row with `snapshot` NULL. The fold would refuse that row alone, so the export adds `{p, NULL}` per period.

### Selections

When `select` squeezes `period`, a struct whose remaining fields are all NULL becomes NULL, so `{2030, NULL}` reads as a NULL `snapshot`. `lift` puts back `{2030, NULL}`.

### The PyPSA tool

- The schema's `partial` adds `period` for a multi-period record. `_unsupported_partial` still refuses `snapshot`.
- With `results_only=True`, `base`'s values fill a series only at the snapshots of the network's periods that the network lacks.
- `build` takes an attribute with `period` or `snapshot` in `varies` as a series, and expands `{p, NULL}` over the timesteps of `p`. A period no row covers takes the entity's static value, from a wholly NULL `snapshot` row or the default.

## Rationale

The rule follows the dimension, so `partial` keeps one meaning and the owner map its index: a layer overrides one value per label of `period`.

A partly NULL tuple keeps the broadcast rule along `timestep`. Without it, a constant over a parent's series would be written per timestep, or leave the parent's older series in force.

`snapshot` stays outside `partial` for two reasons. The owner map contains map rows as written, so a full series would write one map row per snapshot, and every read joins that map. In a benchmark of 4 periods, 730 timesteps and 100 entities, `p` has 100 map rows today, 400 with `period` and about 292,000 with `snapshot`. Under the period rule each period's series also comes from one layer, which is one solve. Per snapshot, a results layer missing hours would leave an older solve's values there without notice.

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

1. `Schema`: derive per multi-dimension outside `partial` its fields named in `partial`, and refuse the attributes above. `_refuse_unfilled`, `_outside`, `_outside_partial` and `_complete_outside_partial` read it.
2. The fold and the read: take `period` from `snapshot.period` where the map is built. In `_joined`, the raw row has no `period` column, so the join compares and projects `snapshot.period` for the index column `period`.
3. The third state of a tuple: the writer's tuple check and its check of rows at one coordinate, `broadcast` flags, `settle` and `build`, `select` with a `snapshot` or `timestep` filter, and the field handling of `WorkingRecord`.
4. The PyPSA tool: add `period`, narrow `_elsewhere`, write `{p, NULL}` in a change-only export.
5. Tests: two of three fields named in `partial`, every field named, `from_period: period`, both refusals, and `tests/test_owner_map.py`'s cases with `period` in `partial`.

The checks:

- A results layer of one period has no row at another period, and its revision's settled values equal today's at every coordinate.
- On a record with `{p, NULL}` rows, a read filtered on `period` still prunes row groups, which needs DuckDB to push a filter on a struct's field into the scan.
- On a multi-period record the size of PyPSA-Eur, with and without `period` in `partial`: bytes and read time over a chain of P per-period layers, plan time, and a static attribute's read as control.

## Rejected ideas

- `snapshot` whole in `partial`, for the cost and the mixed solves given above.
- `partial` spelling a field, as `snapshot.period`. It adds a struct column to the index for what the dimension already says.
- Series over the flat dimensions `period` and `timestep`. Periods may have different timesteps, which a product of two axes cannot state, and a snapshot's properties need a tuple.
- `partial` per attribute. The owner map's index would vary per attribute, where the fold needs one fixed index ([open questions](../../about/open-questions.md#should-partial-ever-be-per-attribute)).
- Leaving it as it is, with layers that grow with the periods solved before.

## Open issues

- If [DEP 41](https://github.com/energy-models/datarecord/pull/171) lands, an attribute over `period` alone and a series over `snapshot` share the `period` column. Whether DEP 41's broadcast and this rule agree is open.
