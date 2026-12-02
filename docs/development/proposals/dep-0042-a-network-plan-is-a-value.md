<!--
SPDX-FileCopyrightText: datarecord contributors

SPDX-License-Identifier: CC-BY-4.0
-->

# DEP 42: a PyPSA network plan is a value a caller changes

| DEP     | 42                                               |
| ------- | ------------------------------------------------ |
| Title   | a PyPSA network plan is a value a caller changes |
| Author  | Jonas Hörsch                                     |
| Status  | Implemented (2026-12-02)                         |
| Created | 2026-12-02                                       |
| Version | Unreleased                                       |

The design landed in [tools](../../reference/tools.md#planning-a-build) and [`Requirements`](../../reference/tools.md#requirements). Where they and this DEP differ, follow those pages.

## Abstract

`PyPSA.plan(record)` returns a `NetworkPlan` whose fields are public: small frames for the snapshots, periods, scenarios, meta and shapes, and per component type a `ComponentPlan` of DuckDB relations. A caller changes a plan with `dataclasses.replace`, and `network()` builds whatever the plan holds. The steps `network()` runs are public too, so a reader can build one type or one series alone.

## Motivation

A modeller who aggregates a network before solving it reads the full record and writes a much smaller network. On a Europe record, `Generator.p_max_pu` is 8,760 snapshots by about 135,000 generators, 9.5 GB of an 11 GB build, while the merged network is small.

A read-only plan gives the caller each series as a relation, but leaves it to build the changed network. A caller that merges some members and keeps the others then needs its own long-to-wide scatter for every series it does not merge, beside the one in datarecord. With a plan it can change, the caller merges in SQL, hands the result back, and datarecord materialises only the merged network.

## Specification

```python
@dataclass(frozen=True)
class ComponentPlan:
    members: DuckDBPyRelation
    attributes: Mapping[str, tuple[DuckDBPyRelation, Flags]]


@dataclass(frozen=True)
class NetworkPlan:
    con: DuckDBPyConnection
    snapshots: pd.DataFrame
    periods: pd.DataFrame | None
    scenarios: pd.Series | None
    meta: Mapping[str, Any]
    shapes: pd.DataFrame | None
    components: Mapping[str, ComponentPlan]
```

| Field        | Holds                                                                                                             |
| ------------ | ----------------------------------------------------------------------------------------------------------------- |
| `snapshots`  | PyPSA's snapshot weightings, indexed by the snapshots; the level names are `snapshot`, or `period` and `timestep` |
| `periods`    | investment period weightings by `period`, `None` for a single-period network                                      |
| `scenarios`  | each scenario's weight, `None` for a deterministic network                                                        |
| `meta`       | the network's `attributes`, `meta` and `crs`                                                                      |
| `shapes`     | the shapes, with geometry as WKT, `None` without any                                                              |
| `components` | each type with members, in build order: Bus, the other types the record holds as dimensions, the entity types     |

`plan()` reads every field but `components` eagerly. It takes them from an empty network built as `build` built one, so they hold what `build` sets.

`members` has a row per member in build order: `entity`, the PyPSA name, `scenario` where the network is stochastic, and the static columns under PyPSA's names, ports collapsed (`bus0`, `efficiency2`). The static step numbers the rows itself.

An attribute relation has `entity`, `scenario` where stochastic, one column per snapshot level, and `value`. A row NULL in every level is the static value, and any other row is a value at its snapshot. A `members` column is the fallback, and a static row of the same name overrides it. A row naming no member or no snapshot is ignored. A record's plan has only rows of the type's members, at most one per coordinate. `network()` reads of `Flags` only whether `snapshot` varies and whether it is broadcast.

The steps:

| Step                        | Does                                                          |
| --------------------------- | ------------------------------------------------------------- |
| `skeleton()`                | a network with `meta`, snapshots, periods and scenarios       |
| `add_static(n, ctype)`      | one type's static frame, or the shapes with `ctype` `"Shape"` |
| `add_series(n, ctype, col)` | one series column                                             |

`network()` is `skeleton()`, then `add_static` for each type in `components` and for the shapes, then `add_series` for each series column. The order rule is skeleton first, then Bus, then a type's static before its series, and each step at most once. A step refuses with `ValueError` where the rule is broken and the network shows it: no bus yet, a type's statics already there, a series already there, or no statics for a series.

`verify(*, scan_series=False)` returns a `Requirements` of what the record guaranteed and a replaced entry need not: an unknown type, a missing required column, a member name on two rows (`names`), and a `bus*` column naming no member of `components["Bus"]` (`dangling`, a new field). With `scan_series`, it also reports a column whose rows name no member (`dangling`) and two rows at one coordinate (`unsupported_values`). `network()` checks unique member keys on every static frame, and one static row per attribute and member. `build` stays `plan(record).network()` and calls no `verify`.

A plan is valid while `con` is open. It keeps its record privately, and `replace` carries it over. `snapshot_keys` gives each snapshot the record's label at its levels, so a snapshot the record lacks matches no label. `series`, `holders`, `columns` and `series_columns` read the public fields. `PyPSACollection.plans` returns one plan per member.

## Rationale

One materialiser. The scatter from long rows to PyPSA's frames is the costly, subtle part of a build: positions, scenario order, outputs that get every member's column. A caller that hands back relations keeps none of it.

The form is what `build` already passes between its halves. Opening it costs no second representation, and `build` and a transformed plan run the same code.

Names are PyPSA's, because the caller speaks PyPSA. It computes merge maps from `network(series=False)` and writes them back under the same column names, ports included.

Public steps let a later reader build one dataframe only when a user reads it, which a lazy PyPSA front end on a record needs.

The cost: the column and label rules of the form become API, so a later change to them is a breaking change. A caller's relation can be a deep lazy tree that DuckDB cannot estimate. DuckDB already underestimates the timed rows of the fold, before any join a plan adds. So a caller hands a relation back as it is, and where DuckDB needs its exact size, materialises a small result as a frame or puts a large one in a `scratch_table`. The caller keeps what the relation scans until `network` returns.

## Usage

A bus merge, in outline. The caller computes `busmap` and the merged frames in pandas from `statics`:

```python
plan = PyPSA.plan(record)
statics = plan.network(series=False)
buses = plan.con.from_df(merged_buses.reset_index(names="entity"))
loads = plan.con.from_df(loads_on_merged_buses.reset_index(names="entity"))
components = {c: p for c, p in plan.components.items() if c != "SubNetwork"}
components["Bus"] = ComponentPlan(buses, merged_bus_attributes)
components["Load"] = replace(components["Load"], members=loads)
n = replace(plan, components=components).network()
```

Each type with a `bus*` column gets its members back this way, and GlobalConstraint its `bus` column.

A series of merged members is the plan's own rows of the members it keeps, by an anti-join on the group map, `UNION ALL` the merged rows from a `GROUP BY` over the group and the snapshot levels. A time aggregation replaces `snapshots` with the representatives and their summed weightings, and regroups every series by the snapshot map.

## Implementation notes

1. `plan()` reads the axes off an empty network, the shapes as a frame, and puts each relation in the public form: the snapshot label unpacked to PyPSA's levels, rows over no `scenario` set at each, rows of other types' members dropped.
2. The static and series steps read the plan's fields, never the record.
3. `verify()`, and the `dangling` field of `Requirements`.

Every existing test passes. A plan with merged buses and generators, rewritten bus columns, no SubNetwork and every other snapshot builds the merged network, and `to_datarecord(..., results_only=True, base=record)` takes its solved network back where a merged member keeps a representative's name.

## Rejected ideas

- A read-only plan alone. The caller then rebuilds the scatter and the network assembly for every series it does not merge.
- A `series=` flag on `build` alone. It saves the memory of a full build, but gives no access to the relations.
- Aggregation inside datarecord. The merge rules are the caller's, and differ per study.
- Writing a merged record layer and building that. It costs a store round trip, and merged members are not entities of the record.

## Open issues

- Whether `Flags` shrinks to what materialising reads: whether `snapshot` varies, and whether it is broadcast.
- Whether `verify()` scans the series by default.
- Whether `to_datarecord` reads a plan back directly, so results of a transformed plan expand without the caller's maps.
