<!--
SPDX-FileCopyrightText: datarecord contributors

SPDX-License-Identifier: CC-BY-4.0
-->

# Tools

This page describes the `Tool` protocol, then the rules of the PyPSA tool in the order the tool reads a record and then writes one.
A tool is a module under `datarecord.tools` that translates between a [record](record.md) and one modelling framework.

## The `Tool` protocol

```python
class Tool(Protocol):
    name: str
    schema: Schema

    def requires(self, record: RecordLike) -> Requirements: ...
    def verify(self, record: RecordLike) -> Requirements: ...
    def build(self, record: RecordLike) -> Any: ...
    def to_datarecord(
        self,
        model: Any,
        con: DuckDBPyConnection,
        *,
        results_only: bool = False,
        base: RecordLike | None = None,
    ) -> RecordLike: ...
```

| Member          | Does                                                                                    |
| --------------- | --------------------------------------------------------------------------------------- |
| `name`          | is the framework's name, which error messages quote                                     |
| `schema`        | is the map from the tool's attribute names to the record's ([below](#the-tools-schema)) |
| `requires`      | returns what the tool needs from this record: dimensions, categories and attributes     |
| `verify`        | returns what the record fails to supply, falsy when the tool can build it               |
| `build`         | returns the framework's own object, built from any `RecordLike`                         |
| `to_datarecord` | presents a framework object as a `RecordLike` whose relations are planned on `con`      |

Each tool's module defines the tool as a module-level object, such as `PyPSA`, and nothing outside `datarecord.tools` imports a tool.
`build` reads `record.con` for its queries, so it builds from a standalone directory as it does from a revision.
`build` raises `UnsupportedRecordError` for a record that `verify` finds unusable.

`to_datarecord` plans its relations on the connection it receives, which is `ws.con` of the [workspace](store.md) that writes them.
Its result goes straight to `store.commit` or `ws.write`.
`base` is the record the layer is committed over as a child, and the record the model was built from.
With `results_only=True` it presents only what a solve produced, as a layer over `base`.
It raises `ValueError` where `results_only` comes without `base`.

### `Requirements`

`Requirements` is what `requires` and `verify` return, with one set per kind of fault.

| Field                    | Contains                                                                                                                |
| ------------------------ | ----------------------------------------------------------------------------------------------------------------------- |
| `dimensions`             | dimensions the tool needs and the schema does not declare                                                               |
| `categories`             | categories the framework has no counterpart for                                                                         |
| `attributes`             | `(category, attribute)` pairs with no value, named in the record's words                                                |
| `unsupported_partial`    | dimensions in `partial` the framework cannot take                                                                       |
| `unsupported_dimensions` | dimensions the record declares that the framework's model has no place for                                              |
| `unsupported_values`     | `(category, attribute)` pairs stored as a curve, or varying along a dimension the framework holds the attribute without |
| `names`                  | labels claimed more than once: by two of the framework's categories, or by two members of one category of a plan        |
| `dangling`               | `(category, attribute)` pairs whose value or rows name a label the record or plan lacks                                 |
| `ignored`                | `(category, attribute)` pairs that the record stores and the category does not take                                     |

A `Requirements` is truthy when any field but `ignored` has an entry.
`a | b` returns a `Requirements` with the union of each field.
`describe()` returns a one-line summary, which `UnsupportedRecordError` quotes.

### The tool's schema

A tool's `Schema` lists, per category, the tool attributes that are renamed or computed, each an `Attr` that lists its source attributes.
An attribute with no entry keeps its name, so an empty `Schema` maps every name to itself.
`Attr.resolve` [settles](record.md) each source attribute before it renames or computes, so a computed attribute combines one row per coordinate of each source.

!!! info "See also"

    [Present a framework object as a record](../howto/present-a-framework-object.md) shows a tool author's `to_datarecord`.

## The PyPSA tool

```python
from datarecord.tools.pypsa import PyPSA, PyPSACollection
```

The PyPSA tool needs the optional extra `datarecord[pypsa]`.
`PyPSA` builds and writes a `pypsa.Network`, and `PyPSACollection` a `pypsa.NetworkCollection`.
Their `schema` is empty, because the record's names are PyPSA's.

### The schema

`to_datarecord` writes every network under one schema, declared from PyPSA's component registry:

| Dimension                        | Is                                                                          |
| -------------------------------- | --------------------------------------------------------------------------- |
| `entity`                         | a component of any type but `Shape` and those with a dimension of their own |
| `ctype`                          | a dimension with `one_of`: the component types                              |
| `bus`, `carrier`, `sub_network`  | a bus, a carrier, a SubNetwork as PyPSA numbers it                          |
| `global_constraint`              | a GlobalConstraint                                                          |
| `line_type`, `transformer_type`  | a standard type                                                             |
| `port`                           | a port's number, as in PyPSA's `bus0`, `bus1`, …                            |
| `connection`                     | a multi-dimension over `(entity, port)`: one port of a component            |
| `snapshot`                       | a timestamp, or a multi-dimension over `(period, timestep)` if multi-period |
| `timestep`, `period`, `scenario` | a timestep, an investment period by its year, a scenario                    |

| Subject                         | Properties                                                       |
| ------------------------------- | ---------------------------------------------------------------- |
| `entity`                        | `ctype`, `carrier`, `sign`, `type`                               |
| `bus`                           | `carrier`, `type`, `x`, `y`, `unit`, `location`                  |
| `carrier`                       | `color`, `nice_name`                                             |
| `sub_network`                   | `carrier`                                                        |
| `global_constraint`             | `bus`, `type`, `sense`, `carrier_attribute`, `investment_period` |
| `line_type`, `transformer_type` | every registry input of the type                                 |
| `connection`                    | `bus`                                                            |

`partial` is `{"entity", "bus", "global_constraint", "port", "scenario", "connection"}`.
`to_datarecord` writes no axis of `ctype`, since a dimension with `one_of` lists its labels.
Its `port` axis lists ports 0 and 1, which PyPSA's registry declares, and any further port a connection has, in ascending order.
So you can add a component's connections at ports 0 and 1 without adding a port first.
Every other registry input is an attribute, `p_nom` among them.
Every component attribute is over `scenario`, except those PyPSA keeps the same in every scenario.
These are `active`, `build_year`, `committable`, `lifetime`, `weight`, `*_nom_extendable`, `*_nom_mod` and the results `*_nom_opt`.

### `verify`

`verify` takes a record or a [selection](#selecting-before-a-build), and reports in a `Requirements`:

| Field                    | Entries                                                                                                                                                            |
| ------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `dimensions`             | `snapshot`, `period` or `scenario`, where the schema lacks it and no selection squeezes it                                                                         |
| `unsupported_partial`    | `snapshot`, where it is in `partial`                                                                                                                               |
| `unsupported_dimensions` | each dimension of the record's own ([a collection](#a-collection))                                                                                                 |
| `categories`             | each `ctype` that PyPSA's registry lacks                                                                                                                           |
| `attributes`             | each required attribute with no row, property or declared default, a port's `bus` among them                                                                       |
| `unsupported_values`     | each attribute stored as a curve, or varying along a dimension PyPSA holds it without, such as a `bus` at a port its type lacks, a one-port type's at a port but 0 |
| `ignored`                | each attribute a type has a value for and does not take                                                                                                            |

When `verify` finds a dimension in `partial` or a dimension it cannot take, it reports nothing else.
It raises `ValueError` for a selection that `build` refuses.

### Entities

`build` builds each type's static frame from its entities, their properties and the rows of attributes over `entity` alone.
A default that differs per type, such as `sign` or `p_set`, is a [`default_by`](schema.md#default_by) on `entity.ctype`.
A row with `entity` NULL applies to each member of the type `build` builds.

### Buses and carriers

A bus is a label of `bus`, and a carrier is a label of `carrier`:

| PyPSA                                                        | Record                                      |
| ------------------------------------------------------------ | ------------------------------------------- |
| `Bus.type`, `carrier`, `x`, `y`, `unit`, `location`          | properties of `bus`                         |
| `Bus.v_nom`, `v_mag_pu_min`, `v_mag_pu_max`, `v_mag_pu_set`  | attributes over `bus`                       |
| `Bus.marginal_price`, `v_mag_pu`, `v_ang`                    | result attributes over `bus`                |
| `Bus.p`, `q`, `control`, `generator`, `sub_network`          | not written                                 |
| `Line.v_nom`, `ShuntImpedance.v_nom`                         | not written                                 |
| `SubNetwork.obj`                                             | not written                                 |
| `Carrier.color`, `nice_name`                                 | properties of `carrier`                     |
| `Carrier.co2_emissions`, `max_growth`, `max_relative_growth` | attributes over `carrier`                   |
| a component's `carrier`                                      | `entity.carrier`, which refers to `carrier` |
| a custom column                                              | see [custom columns](#custom-columns)       |

`bus.x` is a bus's x position, and `x` a line's reactance.
`bus.carrier` defaults to `AC`.

### Global constraints

A GlobalConstraint is a label of `global_constraint`:

| PyPSA                                                 | Record                                                          |
| ----------------------------------------------------- | --------------------------------------------------------------- |
| `GlobalConstraint.bus`                                | `global_constraint.bus`, which refers to `bus`                  |
| `GlobalConstraint.investment_period`                  | `global_constraint.investment_period`, which refers to `period` |
| `GlobalConstraint.type`, `sense`, `carrier_attribute` | properties of `global_constraint`                               |
| `GlobalConstraint.constant`                           | an attribute over `global_constraint`                           |
| `GlobalConstraint.mu`                                 | a result attribute over `global_constraint`                     |

`to_datarecord` writes PyPSA's `""` bus as NULL, and `build` writes NULL back as `""`, which applies the constraint at every bus.

### Standard types

A line type is a label of `line_type`, and a transformer type a label of `transformer_type`.
Every registry column of a type is a property of its dimension, so `transformer_type.s_nom` is apart from a transformer's attribute `s_nom`.
`entity.type` is text that refers to no dimension.
`to_datarecord` writes only the types that PyPSA's library lacks, and `build` adds them to the new network's library.
A library type has the library's values in the built network.

### Ports

Each port of a component is a `connection` tuple `(entity, port)`, and the property `connection.bus` is the bus the port attaches to.
The port is PyPSA's number in `bus0`, `bus1`, …, and a one-port component has its `bus` at port 0.
A per-port input or result is an attribute over `connection`.
`build` turns the tuples of a component back into PyPSA's numbered columns:

<figure class="diagram">
--8<-- "docs/static/tools-ports.svg"
</figure>

`build` names a column by the component type: port 0 of a Generator is `bus`, and port 2 of a Link is `bus2`.
Two ports at one bus are two tuples, so a Link from `north` to `north` keeps both ports.
The `efficiency` row at port 1 is PyPSA's `efficiency`, and at port 2 it is `efficiency2`.
A Process's `rate0`, `rate1`, … are the one attribute `rate`.
`rate` declares no default, and a port with no row keeps PyPSA's default for that port.
`delay` and `cyclic_delay` are over `connection`.

### Results on connections

`p0`, `p1`, … of a Line, Transformer, Link or Process are the attribute `p` over `connection`.
So is the one-port `p` of a Generator, Load, Store, StorageUnit or ShuntImpedance.
Each row has PyPSA's sign for its port, and `q0`, `q1` and `q` are `q`.
A Link's and a Process's own `p` is `p_internal` over `entity`.

### Custom columns

A custom column is a static column that PyPSA's registry lacks, placed on its type's dimension:

| Custom column                                                                                   | Placed as                       |
| ----------------------------------------------------------------------------------------------- | ------------------------------- |
| a text column, such as `Bus.country`                                                            | a property, `bus.country`       |
| a column of a standard type                                                                     | a property                      |
| a column that types of two dimensions have, or that the registry declares over other dimensions | a property                      |
| any other column, such as `Bus.nom_max_onwind_2050`                                             | an attribute over the dimension |

A custom property takes its dtype from its values, and has no default.
A text property named like a dimension refers to that dimension.
`meta["custom_columns"]` lists each component type's custom columns.
`to_datarecord` raises `ValueError` for a custom property that two types of one dimension have with two dtypes.
It also raises for a value of a referring property that names no label.
It raises for a custom column on a Shape, or named `shape_…`, `snapshot`, `timestep`, `period`, `scenario`, `entity` or `connection`.

### A value its type does not take

A row with `entity` NULL applies to every entity, so `set("p_max_pu", 0.9)` applies to a load too.
`build` gives each type only its registry inputs and results, its custom columns, and the names that no type takes.
`verify` lists each left-out `(type, attribute)` in `ignored`.
`build` also leaves out an `entity` property that a type does not take, and `verify` does not list it.

### Snapshots and weightings

A single-period `snapshot` is a `datetime` dimension.
A multi-period `snapshot` is a multi-dimension over `(period, timestep)`, where `timestep` has each timestep once.
`build` rebuilds PyPSA's index from the tuples in axis order.
[`set`](editing.md#set) takes a multi-period snapshot by `period` and `timestep` together, and refuses one alone.

| Attribute                                                                                    | Over       |
| -------------------------------------------------------------------------------------------- | ---------- |
| `scenario_weight`                                                                            | `scenario` |
| `snapshot_weighting_objective`, `snapshot_weighting_stores`, `snapshot_weighting_generators` | `snapshot` |
| `period_weighting_objective`, `period_weighting_years`                                       | `period`   |

A label that no weighting row applies to keeps PyPSA's default, which for a scenario is an equal share.

### Geometry

A shape is the property `shape_{type}` of the label `idx` it outlines, as well-known text (WKT) of dtype `str`.
A `Bus` shape is a property of `bus`, and a component type's of `entity`.
Any other `component`, such as `country`, is a dimension of that name, outside `partial`, with the shapes' `idx` as labels.
Such a dimension is no dimension of the record's own.
So Germany's offshore waters are `country.shape_offshore` at label `DE`.

`to_datarecord` raises `ValueError` for a shape without a `component`, an `idx` or a `type`, and for two shapes with one `(component, idx, type)`.
It also raises for an `idx` that names no label its type writes, and for a `component` that names a dimension of the PyPSA schema.
`meta["crs"]` is the network's coordinate reference system, such as `EPSG:3035`.
`to_datarecord` does not write PyPSA's `srid`.
`build` sets the CRS before it adds a component, and uses `EPSG:4326` where `meta` has no `crs`.
`build` names each shape `"{component} {idx} {type}"`, such as `"Bus DE onshore"`.

### Selecting before a build

`build` and `verify` take a [selection](selecting.md) as they take a record:

| Selected                                       | One label                                            | A list, a slice or a partial date               |
| ---------------------------------------------- | ---------------------------------------------------- | ----------------------------------------------- |
| `period`                                       | a single-period network, without `investment_period` | a multi-period network                          |
| `scenario`                                     | a deterministic network                              | a stochastic network, weights renormalised to 1 |
| a dimension of the record's own                | the member at that label                             | a `PyPSACollection` build                       |
| another dimension, such as `snapshot` or `bus` | refused                                              | the network at those labels                     |

`build` then drops each period left without snapshots, and each entity attached to a dropped bus.
Over fewer periods than the record has, it drops each entity active in none, where `build_year <= period < build_year + lifetime`.
An entity without a row of `build_year` or `lifetime` takes the declared default, else `0` or infinity.
`build` drops each global constraint whose `bus` or `investment_period` names a dropped label, as [`select`](selecting.md#what-goes-with-a-dropped-label) drops any label whose property names a dropped one.
It keeps a global constraint with that property NULL.
A kept scenario that no `scenario_weight` row applies to takes its equal share of the record's scenarios before the renormalisation.
`build` raises `ValueError` for a selection with no snapshot, and for kept scenarios whose weights sum to 0.
It raises for an attribute whose rows name several labels of a dimension PyPSA holds it without, such as `marginal_cost` over `period`.
Over fewer periods, it raises where `build_year` or `lifetime` varies along a dimension the selection keeps.

### Planning a build

A plan is a network held as small tables and DuckDB relations on the record's connection, not yet built.
`PyPSA.plan(record)` returns a `NetworkPlan`, and `PyPSA.build(record)` builds that plan's network and closes the plan.
`plan` takes a selection as `build` does, and raises what `build` raises before it adds a component.

```python
with PyPSA.plan(record) as plan:
    n = plan.network(series=False)  # the statics of `build`, no series value
```

A plan is a scope that holds a temporary table of each axis and of each type's members.
A relation of the plan reads those tables, so it is valid until the plan closes.
When the `with` block exits, or when you call `plan.close()`, datarecord drops the tables, and a relation of the plan then raises when DuckDB runs it.
Without `with`, a plan keeps its tables until you call `close()` or the connection closes.
`PyPSACollection.plans(record)` is a context manager that yields one plan per member, as a `pandas.Series` indexed as the collection, and closes them all when its block exits.

| Property     | What it is                                                                                               |
| ------------ | -------------------------------------------------------------------------------------------------------- |
| `con`        | The record's connection, which every relation of the plan is on                                          |
| `snapshots`  | PyPSA's snapshot weightings, indexed by the network's snapshots                                          |
| `periods`    | PyPSA's investment period weightings, indexed by `period`; `None` on a single-period network             |
| `scenarios`  | Each scenario's weight, indexed by `scenario`; `None` on a deterministic network                         |
| `meta`       | The network's `attributes`, `meta` and `crs`                                                             |
| `shapes`     | The shapes, indexed by name, with `component`, `idx`, `type` and `geometry` as WKT; `None` where none is |
| `components` | A `ComponentPlan` of each type with members, in the order `network` adds them                            |

`plan` reads every property but `components` when it runs, as `build` sets them on the network.
The index of `snapshots` has the levels of PyPSA's snapshots: `snapshot`, or `period` and `timestep` on a multi-period network.
A selection of one period gives `snapshot`.

| Member                      | What it is                                                                                                      |
| --------------------------- | --------------------------------------------------------------------------------------------------------------- |
| `network(series=False)`     | The network `build` returns, without any series value                                                           |
| `series_columns`            | Each type's PyPSA columns that vary over `snapshot`, outputs among them                                         |
| `series(ctype, column)`     | The rows `build` places in `c.dynamic[column]`: `entity`, `scenario` where stochastic, the snapshot and `value` |
| `statics(ctype, column)`    | The values `build` places in `c.static[column]`: `entity`, `scenario` where stochastic, and `value`             |
| `holders(ctype, column)`    | The members `series` has rows of, in `c.static` order                                                           |
| `snapshot_keys`             | A row per snapshot: the record's `label`, PyPSA's index levels and `position` in `n.snapshots`, from 0          |
| `columns(ctype)`            | Each PyPSA column the plan reads from an attribute, with that attribute and its port                            |
| `verify(scan_series=False)` | What `network` needs and the plan lacks ([checking a plan](#checking-a-plan))                                   |
| `replace(**changes)`        | A variant of the plan ([transforming a plan](#transforming-a-plan))                                             |
| `scratch(rel)`              | `rel` copied into a temporary table of the plan's, which `close` drops                                          |
| `close()`                   | Drops the tables of the plan and of its variants                                                                |

`series` takes PyPSA's column, so `series("Link", "efficiency2")` returns the Link's `efficiency` at port 2.
Its snapshot columns are the levels of `snapshots`, which `snapshot_keys` joins to the record's own label.
`series` contains only rows of the type's members at the plan's snapshots, with a value.
A member with no such row keeps its static value, which `network(series=False)` has.
Where a member has rows at some snapshots only, `build` leaves NaN at the others.
`holders` is `c.dynamic[column].columns`, except for a column PyPSA keeps no static value of, such as an output.
`build` then gives every member a column, at the default where it has no row.

`statics` returns one row per member of the type.
Its `value` is the member's static row of the attribute, else its `members` column of the name, else PyPSA's default.
For a column with a series, `statics` returns the static value that a member without a series row keeps.
`value` has the dtype the record declares for the attribute, else the dtype in PyPSA's registry.
`statics` raises `KeyError` for a column that `build` puts in no static frame, such as an output that PyPSA keeps only as a series.
Of `LineType` and `TransformerType`, `build` keeps PyPSA's own values for a member named as one of its standard types, and `statics` returns the plan's.

A plan lists outputs and inputs alike.
PyPSA's registry tells them apart: `network(series=False).c[ctype].defaults.status` starts with `Output` for an output.
A selection's flags can overstate what varies, so a listed column may have no holders.

`columns(ctype)` maps `p0` to `("p", 0)` and a Generator's `p_max_pu` to `("p_max_pu", None)`.
Whether a one-port type's column is at port 0 depends on whether the record holds its attribute per connection.
`PyPSA.attribute_of(ctype, column)` reads PyPSA's registry alone, as `to_datarecord` writes results, and `PyPSA.column_of(ctype, attribute, port)` is its inverse.
A Link's `p` is `("p_internal", None)`, as [results on connections](#results-on-connections) describes.

`series`, `statics` and `snapshot_keys` are lazy relations, which you can join to your own tables on `con`.
`statics` and `snapshot_keys` start from a table of the plan, so DuckDB estimates them at their row count.
Where only one type has rows of the attribute and `replace` has changed neither the type nor `snapshots`, DuckDB estimates `series` as it estimates the record's rows.
Otherwise, and for a record that is no `Record` or selection of one, each restriction to members or snapshots makes DuckDB estimate a fifth of the rows.
Before you join such a `series` to a small table of yours, put the table in a `scratch_table` or materialise the merged result.
`to_datarecord(n, con, results_only=True, base=record)` takes a network that `network()` built, as it takes one `build` built.

### Transforming a plan

`replace(**changes)` returns a variant of the plan with the properties you pass changed, and `network()` builds whatever a plan holds, so only the changed network is ever materialised:

```python
with PyPSA.plan(record) as plan:
    coarse = plan.replace(snapshots=plan.snapshots.iloc[::2] * 2)
    n = coarse.network()  # every other snapshot, each weighing twice
```

`replace` takes `snapshots`, `periods`, `scenarios`, `meta`, `shapes` and `components`, each in the form the property returns, and `attributes` and `members`.
`components` maps only the types that change, each to a `ComponentPlan`, or to `None` to remove a type the plan holds.
`attributes` maps a type to the columns that change, each to an `AttributePlan`, or to `None` to remove a column the type has.
The type keeps its members and every column you leave out.
`members` maps a type to a relation that names in `entity` the members it keeps, after `attributes` of the type apply.
The members stay in the plan's order, and `replace` copies them into a table, so the relation may go once `replace` returns.
With `trim=True`, the default, it also keeps the type's attribute rows and declared `holders` of those members alone.
With `trim=False`, you vouch that they name only those members, and `add_series` raises `ValueError` for a declared holder that is no member.

```python
with PyPSA.plan(record) as plan:
    members = plan.components["Generator"].members
    kept = plan.replace(members={"Generator": members.filter("entity != 'gas'")})
```

`replace` raises `TypeError` for any other keyword, so `dataclasses.replace(plan, ...)` raises too.
It raises `ValueError` for `snapshots` whose index levels are named otherwise than the plan's, because those names are the snapshot columns of every attribute's rows.
It raises `KeyError` where `attributes` or `members` names a type the plan has no member of, where `members` names a member the type does not hold, or where a removal names a type or a column the plan does not have.
It raises `ValueError` where `components` names a type that `attributes` or `members` names too, where `members` keeps no member of a type, and for `trim=False` without `members`.

A variant shares the tables of the plan it came from, and `replace` makes tables only for what changes.
It makes one for new `snapshots`, `periods` or `scenarios`, and one for each type in `components`, or for every type when the scenarios change.
A type in `attributes` keeps the plan's member table, and one in `members` gets a table of the members it keeps.
The `with` block of the plan from `PyPSA.plan`, or `close()` on any plan made from it, drops the tables of the plan and of every variant together.

A `ComponentPlan` holds a type's `members` and `attributes`, which `network` reads as follows.

- `members` has a row per member: `entity`, the member's PyPSA name, `scenario` where the network is stochastic, and the static columns under PyPSA's names, each port's bus and per-port value among them (`bus0`, `efficiency2`).
  `network` adds the members in row order.
- `attributes` maps a PyPSA column to an `AttributePlan` of its `rows`, their [flags](record.md#flags) and its `holders`.
  A row has `entity`, `scenario` where stochastic, a column per level of `snapshots`, and `value`.
  A row NULL in every level is the member's static value, and overrides a `members` column of the same name.
  A row with every level set is the value at its snapshot.
- `network` ignores a row that names no member or no snapshot of the plan, so the rows at the snapshots `coarse` drops above go unread.
  A coordinate takes one row.
- Of the flags, `network` reads only whether `snapshot` is in `varies` and in `broadcast`.
  `Flags(frozenset({"entity", "snapshot"}), frozenset({"snapshot"}))` suits any column, at the cost of one more scan.
- `holders` is an index of the members with a series of the column, as `holders(ctype, column)` returns it, a callable that returns that index, or `None`, the default.
  With `holders`, `add_series` reads the rows once.
  A callable runs only when `add_series` or `holders` of its column needs it, so declaring every column's holders scans none of them yet.
  Without them, it reads the rows twice: once for the members with a row, then to place the values.
  `add_series` raises `ValueError` where a holder is no member of the type, a row is at a member outside `holders`, or a holder has no row.

A plan of a record holds only rows of the type's members, at most one per coordinate.
`components` starts with Bus, then the other types the record holds as dimensions of their own, then the entity types.
`replace` keeps a changed type in its place and adds a new type last.
A bus merge replaces `Bus` and rewrites the `bus*` columns of every other type's `members`, a GlobalConstraint's `bus` among them.
It also removes `SubNetwork`, whose members name the buses before the merge, and `network` builds a plan without SubNetworks.

To merge members of a type, hand back their merged statics as `members` from `con.from_df`.
The rows of each attribute are then the plan's own rows of the members you keep, by an anti-join on your group map, `UNION ALL` the merged rows from a `GROUP BY` of the group and the snapshot levels.
To merge a member's series with the static value of a member that has none, coalesce in SQL with `statics(ctype, column)`.
`statics` reads only the plan's properties, so on a variant it returns what that variant's `network` places.
A time aggregation replaces `snapshots` with the representatives and their weightings, and passes `attributes` with each series column's rows grouped by your snapshot map.
`snapshot_keys` gives each snapshot the record's label at its levels, so a snapshot the record lacks matches no label of it.

```python
with PyPSA.plan(record) as plan:
    clusters = plan.scratch(plan.con.from_df(cluster_map))
    attributes = {
        ctype: {column: clustered(plan, ctype, column, clusters) for column in columns}
        for ctype, columns in plan.series_columns.items()
    }
    coarse = plan.replace(snapshots=reps, attributes=attributes)
    n = coarse.network()
```

Here `cluster_map` is a frame that maps each snapshot to its representative, and `reps` holds the representative snapshots with their weightings.
`clustered` is your function that returns an `AttributePlan`: the column's static rows `UNION ALL` a `GROUP BY` of its `series` joined to `clusters`, the column's flags, and `plan.holders(ctype, column)`.
A clustered member keeps its series, so the plan's holders are the variant's, and `network` reads each grouped column once.
`n` has the plan's members, and each series at the representative snapshots.

Every relation of a plan is on `con`, and stays valid until the plan closes.
`replace` copies the `members` you hand in into a table, so the relation and what it reads may go once `replace` returns.
It reads the `attributes` rows you hand in each time it reads a series or a static frame.
A table those rows read must stay while you read the variant, and a pandas frame stays alive with the relation made from it.
`scratch(rel)` copies `rel` into a temporary table on the plan's tables, which `close` drops with the plan's own, so the table lasts as long as the variant.
DuckDB can underestimate the timed rows of a record, and a join of yours over them adds to that.
Hand a relation back as it is, and where DuckDB needs its exact size, materialise a small result as a frame and put a large one in `scratch`.
`to_datarecord(n, con, results_only=True, base=record)` takes a network a variant built, where each member and bus has a name of `record` and the snapshots are some of `record`'s.
A merged member keeps the name of one of the members it merges.

### Checking a plan

A plan of a record that `PyPSA.verify` accepts holds what `network` needs.
A variant need not, and `verify()` returns a [`Requirements`](#requirements) of what it lacks:

| Field        | Reports                                                                                                                  |
| ------------ | ------------------------------------------------------------------------------------------------------------------------ |
| `categories` | a type PyPSA does not know                                                                                               |
| `attributes` | `(type, column)`: a required PyPSA column that neither `members` nor `attributes` holds and the record has no default of |
| `names`      | a member name that two rows of `members` hold                                                                            |
| `dangling`   | `(type, column)`: a `bus*` column naming a bus that no member of `Bus` is                                                |

`verify()` reads the plan's member tables and no attribute row.
`verify(scan_series=True)` also reads every row of every attribute.
It reports in `dangling` a column whose rows name no member, and in `unsupported_values` a column with two rows at one coordinate.
Of two rows at one snapshot, `network` keeps either.
`build` calls no `verify`, and `network` always raises `ValueError` where two rows of `members`, or two static rows of an attribute, hold one member.

### Building a plan step by step

`network()` runs these steps, which are public, so you can build one type or one series alone:

| Step                           | What it does                                                                    |
| ------------------------------ | ------------------------------------------------------------------------------- |
| `skeleton()`                   | Returns a network with the plan's `meta`, snapshots, periods and scenarios      |
| `add_static(n, ctype)`         | Adds a type's static frame to `n`, and with `ctype` `"Shape"` the plan's shapes |
| `add_series(n, ctype, column)` | Adds one series column of a type to `n`: the rows of `series(ctype, column)`    |

`network()` runs `skeleton()`, `add_static` for each type of `components` and for `"Shape"`, then `add_series` for each of `series_columns`.
The steps follow one order: `skeleton()` first, then `add_static(n, "Bus")`, then a type's static before its series, and each step once per network.
A step raises `ValueError` where `n` shows the order broken: another type's statics before Bus's, a series before its type's statics, or a type's statics or a series that `n` holds already.
`add_static` leaves out a member named as one of PyPSA's standard types, which keeps the library's values.
`add_series` places values by the plan's tables of snapshots and members, and where `n`'s snapshots or the type's members differ from the plan's, by a table of `n`'s for that call.
Where the column's `AttributePlan` has `holders`, `add_series` reads its rows once, and otherwise twice.

```python
with PyPSA.plan(record) as plan:
    n = plan.skeleton()
    plan.add_static(n, "Bus")
    plan.add_static(n, "Generator")
    plan.add_series(n, "Generator", "p_max_pu")
```

`n` then has the buses and generators of `build`, and the generators' `p_max_pu` series alone.

### Writing results

`to_datarecord(n, con)` writes the whole network, its frames in PyPSA's order.
It adds each carrier that `n.carriers` lacks, writes PyPSA's `""` carrier as NULL, and writes a value shared by every scenario with `scenario` NULL.
It leaves out a static value at its default, so an unsolved network has no result.
It writes each input at a port, at its default too, and each custom column placed as an attribute.
It raises `UnsupportedRecordError` for two types with one name, and `ValueError` for a property that differs between scenarios.

`to_datarecord(n, con, base=record)` writes only what changed from `base`:

| Value          | Written where                                                                      |
| -------------- | ---------------------------------------------------------------------------------- |
| a static value | it differs from `base`'s resolved value, or from the default where `base` has none |
| a series       | whole, where it differs from `base`'s at one snapshot or more                      |
| an axis        | whole, always                                                                      |

A value with `scenario` NULL is left out only where `base` resolves the same value at each scenario.
An input at a port or a custom column placed as an attribute is written wherever `base` has no value for it.
A value set back to its default over a `base` with another is written.
Values compare exactly, and NULL equals NULL.
The schema declares each property that `base` declares on a dimension of the network and the network lacks, such as a snapshot property another tool added.
The network has no column for it, so the store fills it from `base` on commit ([property columns a layer omits](layers.md#property-columns-a-layer-omits)).
`to_datarecord` raises `ValueError` where `base` is a selection, has a dimension of its own, or has other investment periods than the network.

`to_datarecord(n, con, results_only=True, base=record)` presents only the solve's results:

```python
results = PyPSA.to_datarecord(n, ws.con, results_only=True, base=inputs.record)
solved = store.commit(results, parent=inputs)
```

- The layer has the results and the intermediate results they need, at their defaults too. It has no input, shape or standard type.
- A result of `base` that the solve does not write again is NULL, at the scenarios, buses, global constraints, entities and connections the network has.
- A series is written at the network's snapshots, and `base`'s values stand at the others.
- Over a multi-period `base`, a result such as `p_nom_opt` is written for the entities active in the network's periods.
- Over a selection, [`lift`](selecting.md#lift) puts each row back at the squeezed labels.
- The layer restates the `sub_network` axis with the solve's SubNetworks, empty where the solve has none. It writes no such axis where neither the solve nor `base` has one.
- Over a network with fewer buses or entities than `base`, the layer leaves the `sub_network` axis to `base`. It also leaves to `base` the results that name a SubNetwork, such as `slack_bus` and a line's `sub_network`.

With `results_only=True`, `to_datarecord` raises `ValueError` for:

- a missing `base`.
- a deterministic network over a `base` with scenarios, rather than over the selection at one scenario.
- a result over no `scenario` from fewer scenarios than the record has.
- a multi-period network over a single-period `base`, or a single-period one over a multi-period `base` that squeezes no period.
- a network over a record with a dimension of its own, rather than over the selection at one label.

A snapshot, bus, global constraint or entity that `base` lacks is refused on commit, where a row names it, so a caller may map the network's labels onto `base`'s before the commit.

### A collection

`PyPSACollection` writes and builds a `pypsa.NetworkCollection`, each member through `PyPSA`.
Its dimension is the name of the collection's one index level, either `period` or a dimension of the record's own.
A record has at most one dimension of its own.
`to_datarecord` checks every member before it returns, and raises `ValueError` for:

- `base` without `results_only=True`.
- an index of more than one level, or one named for a dimension of the PyPSA schema but `period`.
- an index named for a dimension that the members' shapes make.
- a `base` with another dimension of its own.
- members that differ where they must agree.
- a member that orders shared labels otherwise than the members before it.

Two floats agree within `numpy.isclose`'s default tolerance, and other values agree where equal.
The record's `meta` and `crs` are the first member's.
`verify` checks each member as `PyPSA.verify` checks a selection, and reports what any member lacks.
`build` raises `ValueError` for a single-period record without a dimension of its own.
`verify` reports each dimension of its own of a record with several in `unsupported_dimensions`, and `build` raises `UnsupportedRecordError` for it.

#### Over `period`

`to_datarecord` writes a myopic solve as one multi-period network with every member's period.
Each member is deterministic and has its own period alone.
Two members that hold an entity active and give it different static values are refused.
An asset that a later member lacks is retired, its `lifetime` ending at the first period without it.
An asset held again after a gap is refused.
`to_datarecord` numbers the SubNetworks once for the whole network.
`build` gives member `p` as `PyPSA.build(record.select(period=[p]))`.

#### Over a dimension of its own

`to_datarecord` adds the dimension to the schema and to `partial`.
An attribute whose values agree across the members is written once, as declared, and one whose values differ varies over the dimension.
A later layer whose values differ widens the attribute's `dims` by the dimension.
Members must have the same snapshots, components, schema and custom columns.
Their axes are one union in the first member's order, and a label's properties agree across them.
`build` gives member `label` as `PyPSA.build(record.select(dim=label))`.
Results of a collection of fewer labels than `base` has are at each member's label, even where the members agree.
They leave the other labels, the dimension's axis and the SubNetworks to `base`.
`to_datarecord` raises `ValueError` for a member's label that `base`'s axis of the dimension lacks.

!!! info "See also"

    [Use the PyPSA tool](../howto/use-the-pypsa-tool.md) shows a build, a solve, a selection, a change-only export and a collection.
    [The API reference](api/tools.md) lists every signature.
