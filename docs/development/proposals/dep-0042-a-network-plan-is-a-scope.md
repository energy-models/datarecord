<!--
SPDX-FileCopyrightText: datarecord contributors

SPDX-License-Identifier: CC-BY-4.0
-->

# DEP 42: a PyPSA network plan is a scope a caller varies

| DEP     | 42                                              |
| ------- | ----------------------------------------------- |
| Title   | a PyPSA network plan is a scope a caller varies |
| Author  | Jonas Hörsch                                    |
| Status  | Implemented (2026-12-02)                        |
| Created | 2026-12-02                                      |
| Version | Unreleased                                      |

The design landed in [tools](../../reference/tools.md#planning-a-build) and [`Requirements`](../../reference/tools.md#requirements). Where they and this DEP differ, follow those pages.

## Abstract

`PyPSA.plan(record)` returns a `NetworkPlan`, a scope that holds a temporary table of each axis of the network and of each component type's members, and DuckDB relations over them. `plan.replace(...)` returns a variant on the same scope, and `network()` builds whatever a variant holds. Leaving the plan's `with` block drops the tables of the plan and of every variant.

## Motivation

A modeller who aggregates a network before solving it reads the full record and writes a much smaller network. On a Europe record, `Generator.p_max_pu` is 8,760 snapshots by about 135,000 generators, 9.5 GB of an 11 GB build, while the merged network is small.

A read-only plan gives the caller each series as a relation, but leaves it to build the changed network. A caller that merges some members and keeps the others then needs its own long-to-wide scatter for every series it does not merge, beside the one in datarecord. With a plan it can vary, the caller merges in SQL, hands the result back, and datarecord materialises only the merged network.

## Specification

```python
@dataclass(frozen=True)
class ComponentPlan:
    members: DuckDBPyRelation
    attributes: Mapping[str, tuple[DuckDBPyRelation, Flags]]


class NetworkPlan:  # frozen, and a context manager
    con, snapshots, periods, scenarios, meta, shapes, components  # read-only

    def replace(self, **changes) -> NetworkPlan: ...
    def close(self) -> None: ...
```

The properties hold what `build` sets on the network: each axis's weightings indexed by its labels, the snapshot levels named `snapshot`, or `period` and `timestep`, then `meta`, the shapes with geometry as WKT, and each type with members in build order: Bus, the other types the record holds as dimensions, then the entity types.

`plan()` puts the snapshots, periods and scenarios, with their weightings, in a table each, and the members of each type in a table with their position in `c.static`. Each table is entered on one `ExitStack`, which `close()` and the plan's `__exit__` close. Without `with`, the tables stay until `close()` or until the connection closes.

`replace(**changes)` takes the properties as keywords and returns a frozen variant on the same stack. It makes a table only for what changes: the new snapshots, periods or scenarios, and the members of each type in `components`, or of every type when the scenarios change. `components` names only the types that change, and `None` leaves the variant without a type. `close()` on any plan of a family drops the tables of all of them. `replace` raises `TypeError` for another keyword, which `dataclasses.replace` passes too, and `ValueError` for snapshots under other level names than the plan's.

`members` has a row per member in build order: `entity`, the PyPSA name, `scenario` where stochastic, and the static columns under PyPSA's names, ports collapsed (`bus0`, `efficiency2`). An attribute relation has `entity`, `scenario` where stochastic, one column per snapshot level, and `value`. A row NULL in every level is the static value, which overrides a `members` column of the name. A row naming no member or no snapshot is ignored. `network()` reads of `Flags` only whether `snapshot` varies and whether it is broadcast.

`replace` copies `members` into the type's table, so what that relation reads may go once `replace` returns. It reads the `attributes` relations whenever it reads a series or a static frame, so what they read stays until the build is done.

`series` restricts a type's rows to its members only where `replace` changed the type, and to the snapshots only where it changed the type or the snapshots, or the record is no `Record` or selection. `add_series` places the rows of `series` by the plan's tables, or by a table for the call where the network has other snapshots or members.

`network()` is `skeleton()`, then `add_static` for each type in `components` and for the shapes, then `add_series` for each series column. These steps are public. Skeleton comes first, then Bus, then a type's static before its series, each step at most once, and a step refuses with `ValueError` where the network shows that order broken.

`verify(*, scan_series=False)` returns a `Requirements` of what the record guaranteed and a variant need not: an unknown type, a missing required column, a member name on two rows (`names`), and a `bus*` column naming no member of `components["Bus"]` (`dangling`, a new field). With `scan_series`, it also reports a column whose rows name no member (`dangling`) and two rows at one coordinate (`unsupported_values`). `network()` refuses a repeated member key or two static rows of an attribute at one member. `build` is `plan(record).network()` with the plan closed after, and calls no `verify`. `PyPSACollection.plans(record)` is a context manager yielding one plan per member.

## Rationale

One materialiser. The scatter from long rows to PyPSA's frames is the subtle part of a build, and a caller that hands back relations keeps none of it.

The form is what `build` already passes between its halves, and names are PyPSA's, because the caller computes merge maps from `network(series=False)`. Public steps let a later reader build one dataframe only when a user reads it.

A scope builds each table once. The axes and member keys that every series column joins are tables for the whole plan, so a build changes the catalogue a handful of times rather than twice per column, and DuckDB estimates each join with them at its size. `replace` knows what it changed, so `series` restricts only rows that can fall outside, and DuckDB keeps estimating an unchanged type's rows as it estimates the record's. Since `add_series` reads `series`, the two agree by construction.

`plan()` makes every member table eagerly: it reads each type's members anyway to restrict the rows of an attribute several types share, so a table made on first use would read them twice.

The cost: the column and label rules of the form become API, so a later change to them is a breaking change. A relation of a plan fails once the plan closes, and a plan used without `with` holds its tables until the connection closes. Closing any variant closes its whole family. A caller's relation can be a deep lazy tree that DuckDB cannot estimate. A changed type's `series` and `add_series` restrict its rows twice, once in `series` and once by the scatter's own joins.

## Usage

A merge of generators and a time aggregation. The caller computes the merged statics, their rows and the representative snapshots from `statics` and `series`:

```python
with PyPSA.plan(record) as plan:
    gens = ComponentPlan(plan.con.from_df(merged_generators), merged_rows)
    merged = plan.replace(
        snapshots=reps, components={"Generator": gens, "SubNetwork": None}
    )
    n = merged.network()
```

A bus merge also replaces `Bus` and each type with a `bus*` column. A merged series is the plan's rows of the members kept, `UNION ALL` the rows grouped by the group and the snapshot levels.

## Implementation notes

1. `Index` holds a frame and its table. `plan()` makes the tables on one stack, and `replace` adds to it.
2. The static and series steps, `statics`, `holders`, `snapshot_keys` and `verify` read the plan's tables, never the record.
3. `verify()`, and the `dangling` field of `Requirements`.

Every existing test passes, a merged plan builds the merged network, and `to_datarecord(..., results_only=True, base=record)` takes its solved network back. On a network of 2,000 generators with 10 series over 8,760 snapshots, `plan(record)` and `network()` made 5 tables where the frame version made 24, and took a median 4.7 s rather than 5.0 s over five runs.

## Rejected ideas

- A read-only plan alone. The caller then rebuilds the scatter and the network assembly for every series it does not merge.
- A `series=` flag on `build` alone. It saves the memory of a full build, but gives no access to the relations.
- Aggregation inside datarecord. The merge rules are the caller's, and differ per study.
- Writing a merged record layer and building that. It costs a store round trip, and merged members are not entities of the record.
- Frames changed with `dataclasses.replace`, the first version of this DEP. Each join tabled an axis anew, two tables per series column, after each of which DuckDB rebinds every open relation, and `series` guessed changes from object identity.
- Tables dropped when the plan is garbage collected. The drop would run at a moment no caller chose, possibly after the connection closed, and each drop rebinds the relations open at that moment.

## Open issues

- Whether `Flags` shrinks to what materialising reads: whether `snapshot` varies, and whether it is broadcast.
- Whether `verify()` scans the series by default.
- Whether `to_datarecord` reads a plan back directly, so results of a variant expand without the caller's maps.
