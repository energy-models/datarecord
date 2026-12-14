<!--
SPDX-FileCopyrightText: datarecord contributors

SPDX-License-Identifier: CC-BY-4.0
-->

# DEP 44: a tool writes a custom column once declared

| DEP     | 44                                          |
| ------- | ------------------------------------------- |
| Title   | a tool writes a custom column once declared |
| Author  | Jonas Hörsch                                |
| Status  | Draft (2026-12-11)                          |
| Created | 2026-12-11                                  |

## Abstract

A custom column is a column of a PyPSA network that you declare on the source `PyPSA.to_datarecord` returns, whether or not `base` declares it already. The commit drops a column that neither PyPSA's registry nor the record's schema knows and is not declared, with a warning, or raises with `raise_on_unknown=True`.

## Motivation

A rolling-horizon workflow adds load shedding as a linopy variable, and PyPSA puts its solution in `n.buses_t["p_shed"]`. Today `to_datarecord` drops that column without an error:

| Custom column | Full export                              | `results_only=True` |
| ------------- | ---------------------------------------- | ------------------- |
| static        | written, its spec inferred, with no unit | dropped             |
| a time series | dropped                                  | dropped             |

A result beyond PyPSA's registry cannot reach the record, and a full export gives static columns a spec nobody chose.

## Specification

A custom column is a static column or a time series of a network that is declared on the source, whether or not `base` declares it already. A column that neither PyPSA's registry nor the source's schema declares (an unknown column) is written only once declared. A column that `base` declares and the source does not is a regular column of the record: a full export writes it as part of `base`'s schema, and a results layer leaves it.

| Write                                                   | The layer contains                                                           |
| ------------------------------------------------------- | ---------------------------------------------------------------------------- |
| `to_datarecord(n, con)`                                 | the registry's columns and the names declared on the source                  |
| `to_datarecord(n, con, base=record)`                    | `base`'s schema, the registry's columns and the names declared on the source |
| `to_datarecord(n, con, results_only=True, base=record)` | PyPSA's results and the names declared on the source                         |

`source.declare(names, spec=None)` declares one name or several, in place, on the source:

- A dotted `dim.name` declares a property of the dimension `dim`, and a plain name declares an attribute, as `WorkingRecord.set` names them. A `spec` must be a `PropertySpec` for a dotted name and an `AttributeSpec` for a plain one, or a mapping whose keys `declare` lays over the inferred spec before validating it as that kind.
- With `spec=None`, the tool infers the dtype from the values and the dimensions from where the column is. The name sets the kind. A text column under a plain name is a `str` attribute.
- An attribute's column dimensions may be fewer than its spec's. The tool writes NULL in the others, which the [broadcast rule](../../reference/data-model.md#the-broadcast-rule) reads as every label. A column dimension the spec lacks is refused.
- Over a [selection](../../reference/selecting.md), the inferred dimensions include the squeezed ones PyPSA holds, in practice `scenario`, and the tool lifts the rows back with `Selection.lift_over(dims, rel)`.
- A name the schema already declares goes through `declaring`, the helper in `schema/schema.py`: an equal spec changes nothing, a change [`compatible_with`](../../reference/schema.md#compatibility) accepts widens the schema, and any other change is refused.
- `declare` refuses a name declared twice on one source, a dotted name in a results layer or for a time series, a time series of text, a plain name for a column only a property can contain (one on types of two dimensions, on a standard type, or named like a registry attribute over other dimensions), and any call after the source has been read.

`PyPSA.to_datarecord` and `PyPSACollection.to_datarecord` take `raise_on_unknown: bool = False`. When `store.commit` first reads the source's schema, before it writes a file, the tool drops each undeclared unknown column with a `UserWarning`. With `raise_on_unknown=True` it raises `ValueError` with the same message instead, which lists the names in the form `declare` takes:

```text
UserWarning: the network's columns ['bus.country', 'p_shed'] are declared neither by PyPSA nor by the record, so the layer leaves them out; declare each on the source before the commit, such as `source.declare(['bus.country', 'p_shed'])` (https://energy-models.github.io/datarecord/reference/tools/#custom-columns)
```

A column that `base` declares never warns.

`Selection.lift(attribute, rel)` stays, and `Selection.lift_over(dims, rel)` lifts rows over the dimensions it is given, so a tool lifts rows of an attribute the base does not declare yet.

## Rationale

An inferred spec is a guess the caller never sees, and every child revision inherits it. A declaration is where the caller sets the unit and description that issue #207 asks for.

An undeclared unknown column warns by default, though datarecord fails fast elsewhere, because the caller did not ask for it and networks carry helper columns. The flag keeps failing fast a choice for each workflow, such as `True` in CI.

One rule holds for every write, because every revision may become the parent of the next, and a column should mean the same wherever it sits in the tree.

A results layer writes only the names declared on its own source. The schema cannot tell an earlier block's result, such as `p_shed`, from an input such as `country`, so a block that computes `p_shed` again declares it again.

`declare` acts in place on the source, because the source is the one object the caller holds between `to_datarecord` and `commit`. A store caches each revision's `Record` and shares it between readers, so a declaration on it would leak into every other reader.

The name sets the kind, as it does for `WorkingRecord.set` and for `declare` on a working record in DEP 37 (PR #125). One spelling for a property across the API is easier to learn than a placement rule.

One helper, shared with `WorkingRecord.declare` in DEP 37, checks that a widened schema is valid and compatible. This DEP lands it first, because DEP 37 is larger and still in review.

DEP 27 (PR #124) would move `results_only=True` to a method `results(model, base)`. `declare` lives on the source either returns, so the two DEPs are independent.

The cost: a full export of a network with custom columns, such as PyPSA's `ac_dc_meshed` with `Bus.country`, now commits without them and warns, where today it writes them. An export that ignores the warning loses those columns. A full export over `base` declares `base`'s attributes too, so a network that dropped one commits and reads `base`'s values, where today the commit is refused.

## Usage

```python
source = PyPSA.to_datarecord(n, ws.con)
source.declare(["bus.country", "carrier.marginal_cost"])
root = store.commit(source, parent=None)

results = PyPSA.to_datarecord(solved, ws.con, results_only=True, base=root.record)
results.declare(
    "p_shed",
    AttributeSpec(dtype="float", dims={"bus", "scenario", "snapshot"}, unit="MW"),
)
results.declare("shed_total")
store.commit(results, parent=root)
```

The root has `bus.country` and `carrier.marginal_cost` as properties. The results layer has `p_shed` in MW and `shed_total`, an attribute over `bus` and `scenario` with an inferred spec.

## Implementation notes

1. A helper in `schema/schema.py` builds the widened schema and refuses what `compatible_with` refuses.
2. `Selection.lift_over(dims, rel)`, which `lift` calls.
3. The PyPSA source splits its schema: one without declarations for `to_datarecord`'s checks, and the full one, read at commit, which warns or raises on an undeclared unknown column.
4. Time series and static-plus-series custom columns are written, padded with NULL in declared dimensions they lack.
5. A results source writes its declared names and restates `base`'s rows of them as for any result.
6. A collection's source stacks its members when it is first read, so `declare` reaches every member.

Tests pass names to `export_network` explicitly, with `raise_on_unknown=True`.

## Rejected ideas

- Write every custom column automatically. That is today's silent inference, and a time series has no spec to infer a unit from.
- Raise on every undeclared unknown column. Networks carry helper columns the caller never meant to write, and `raise_on_unknown=True` gives this per workflow.
- A rule for a root and another for a child over `base`. Every revision may become a parent.
- A `Declared` wrapper that `declare` returns: two objects for one write.
- Declaring on the base `Record` or a `WorkingRecord` over it. A store shares and caches each `Record`.
- A `meta["custom_results"]` list of the `base` columns a results layer writes again. A block that declares its result needs none.
- A public `custom_columns` listing. The warning lists the same names, and a listing invites declaring everything without a look.
- Inferring the kind from the network's placement rule. The same name could change kind between two networks.

## Open issues

- A results layer leaves an edited input as `base` has it, without a warning. A caller who means to write it declares the name.
