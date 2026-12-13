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

A myopic workflow solves one investment period at a time. It solves `record.select(period=2030)` and commits `to_datarecord(n, con, results_only=True, base=view)` as a child. `snapshot` is outside `partial`, so a layer restates each series it touches whole, and the results writer fills the other periods with `base`'s values ([issue #218](https://github.com/energy-models/datarecord/issues/218)). In a chain of P solves, the k-th layer restates the k − 1 periods solved before it.

`period` in `partial` does not help today: a series is over `snapshot`, and the owner map's index is `attribute.dims ∩ partial`.

## Specification

### The schema

- The rule holds for every multi-dimension outside `partial` and every dimension in it. A field `from_period: period` is not named in `partial`. `Schema` derives the fields named in `partial` per multi-dimension.
- A multi-dimension with every field named in `partial` is patched per tuple. Its properties still cannot categorise, and the fold drops rows by removed field labels, not removed tuples, so a tuple removed and added again gets its old values back.
- datarecord refuses an attribute over a dimension in `partial` and a multi-dimension with a field named like it, as today. It also refuses an attribute over two multi-dimensions outside `partial` with a field named like one dimension in `partial`. Each would give an owner map column two sources that may disagree.

This breaks existing schemas. `period` in `partial` changes how every series over `snapshot` is restated. `connection` over `(entity, bus)` outside `partial` becomes whole within each entity and bus in `partial`, not every connection at once ([layers](../../reference/layers.md#partial)). datarecord reads a `resolved/` map written before this change wrongly until you materialise it again.

### Tuples

A tuple of a multi-dimension outside `partial` is whole, NULL, or sets every field named in `partial` and leaves the others NULL. The broadcast rule applies per field: `{2040, NULL}` covers every tuple of 2040, and a whole tuple is more specific. The writer refuses any other partly NULL tuple. `snapshot.period` is NULL exactly where the tuple is NULL.

`flags` name the plain `period`. A whole tuple puts `snapshot` and `period` in `varies`, `{p, NULL}` puts `period` in `varies` and `snapshot` in `broadcast`, and a NULL tuple puts `snapshot` in `broadcast`.

### The owner map

Its index stays the dimensions in `partial` with `attribute`. A map row of an attribute over `snapshot` takes its `period` from `snapshot.period`. In step 2 of the fold, a row with `period` set counts as setting `snapshot`.

- A child's `{p, NULL}` at a parent's map row, with the same labels on `partial`, therefore replaces the series of `p`, as a constant replaces a series today.
- The fold refuses a NULL tuple over a parent row that sets `period`, unless the layer also holds `{p, NULL}` there, or whole tuples as below.
- A child's map row may set a dimension in `partial` that the parent's leaves NULL, as `(gas, high, 2030)` does under `(gas, NULL, 2030)`. The parent's row then stays, and the fold refuses `{p, NULL}` over its rows that set `timestep`. The layer writes whole tuples along the parent's timesteps of `p`, as today.
- Step 1 drops each parent map row whose `period` is a removed period. A removed tuple whose period stays is dropped at read, as now.
- When a child adds `period` to `partial`, the fold splits each parent series row, NULL on `period`, by the periods its layer wrote.

### Edits

`set` restates a map row within its period alone. `set("p_max_pu", series, entity="gas")` over some timesteps of 2030 stages gas's other 2030 timesteps and leaves 2040 to the parent. A constant over a base series is staged as one NULL tuple and once as `{p, NULL}` per period the base sets, so it also replaces a NULL-snapshot constant of the base. A constant that sets a dimension in `partial` the base's series leaves NULL, such as `scenario`, is staged as whole tuples along the base's timesteps. Where the base has no series, `set` stages the NULL tuple alone.

Over a series the network makes static, `to_datarecord(n, con, base=...)` writes one row with `snapshot` NULL. The fold would refuse that row alone, so the export adds `{p, NULL}` per period, or whole tuples where the fold requires them.

### Selections

When `select` squeezes `period`, a struct whose remaining fields are all NULL becomes NULL, so `{2030, NULL}` reads as a NULL `snapshot`. Where a NULL tuple of the base also applies, the selection keeps the `{2030, NULL}` row, the more specific. `lift` puts `{2030, NULL}` back only where the squeezed field is named in `partial`, and leaves `snapshot` NULL otherwise.

### Settling

[`settle`](../../reference/record.md#settle) treats each dimension in `labels` by whether it is in `varies`, `broadcast` or both. A multi-dimension with a field named in `partial` is treated per field instead. A row expands over the tuples that match the fields it sets: a whole tuple matches itself, `{p, NULL}` every tuple of `p`, and a NULL tuple every tuple. The pattern of set dimensions that picks the most specific row has a bit for `period`, which `{p, NULL}` and whole tuples set, and one for `snapshot`, which whole tuples alone set.

| An entity's rows                                                   | `settle` returns                                                                                  |
| ------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------- |
| `{p, NULL}` alone                                                  | the value at each tuple of `p`                                                                    |
| `{p, NULL}` and whole tuples of `q`                                | each period settled by its own rows                                                               |
| a NULL tuple beside the others                                     | the more specific row at each tuple, and the NULL tuple's value only in periods no other row sets |
| two rows with one pattern at one tuple                             | both rows, as today                                                                               |
| whole tuples at `(gas, high)` over a parent's `(gas, NULL)` series | the child's rows at `high`, as the fold refuses `{p, NULL}` there                                 |
| no row in a period                                                 | no row there                                                                                      |

Where `period` is in `varies` and `snapshot` is not, `settle` joins on `period` alone. `filter=False` keeps a `{p, NULL}` row whose period is outside `labels` as written.

### The PyPSA tool

- The schema's `partial` adds `period` for a multi-period record. `_unsupported_partial` still refuses `snapshot`.
- With `results_only=True`, `base`'s values fill a series only at the snapshots of the network's periods that the network lacks.
- `build` takes an attribute with `period` or `snapshot` in `varies` as a series, and expands `{p, NULL}` over the timesteps of `p`. A period no row covers takes the entity's static value, from a wholly NULL `snapshot` row or the default.

## Rationale

The rule follows the dimension, so `partial` keeps one meaning and the owner map its index.

A partly NULL tuple keeps the broadcast rule along `timestep`. Without it, a constant replacing a parent's series would be written per timestep, or leave the parent's older series in force.

`snapshot` stays outside `partial` for two reasons. The owner map contains map rows as written, so a full series would write one map row per snapshot, and every read joins that map. In a benchmark of 4 periods, 730 timesteps and 100 entities, `p` has 100 map rows today, 400 with `period` and about 292,000 with `snapshot`. Under the period rule each period's series also comes from one layer, which is one solve. Per snapshot, a results layer missing hours would leave an older solve's values there without notice.

The costs:

- `_choices` ranges over `2^len(partial)` patterns for every shape, twice as many.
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
3. The third state of a tuple: the writer's checks, flags, `settle`, `build`, `select`'s `snapshot` and `timestep` filters, and `WorkingRecord`'s field handling.
4. The PyPSA tool: settle `snapshot` before `_series_frame` places rows, read only a wholly NULL `snapshot` as static in `_assign_static`, add `period`, narrow `_elsewhere`, write `{p, NULL}` in a change-only export, and subtract from `_unheld`'s `varies` the dimensions in `partial` that the attribute's multi-dimensions' fields are named like.
5. Tests: two of three fields named in `partial`, every field named, `from_period: period`, the refusals, and `tests/test_owner_map.py`'s cases with `period` in `partial`.

The checks:

- New cases in `tests/settle_cases.json` for each row of the settling table, run with exact and with overstated flags.
- A results layer of one period has no row at another period, and its revision's settled values equal today's at every coordinate.
- On a record with `{p, NULL}` rows, a read filtered on `period` still prunes row groups, which needs DuckDB to push a filter on a struct's field into the scan.
- On a multi-period record the size of PyPSA-Eur, with and without `period` in `partial`: bytes and read time over P per-period layers, plan time, and a static attribute's read.

## Rejected ideas

- `snapshot` whole in `partial`, for the cost and the mixed solves given above.
- `partial` spelling a field, as `snapshot.period`, which adds a struct column to the index.
- Series over the flat dimensions `period` and `timestep`. Periods may have different timesteps, which a product of two axes cannot state, and a snapshot's properties need a tuple.
- `partial` per attribute, which the fold's one fixed index rules out ([open questions](../../about/open-questions.md#should-partial-ever-be-per-attribute)).
- Leaving it as it is, with layers that grow with the periods solved before.

## Open issues

- If [DEP 41](https://github.com/energy-models/datarecord/pull/171) lands, an attribute over `period` alone and a series over `snapshot` share the `period` column. Whether DEP 41's broadcast and this rule agree is open.
