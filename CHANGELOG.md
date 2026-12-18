<!--
SPDX-FileCopyrightText: datarecord contributors

SPDX-License-Identifier: CC-BY-4.0
-->

# Changelog

All notable changes to datarecord are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Changed

- Breaking: a schema refuses a name that mathspec reserves, such as `sum`,
  `count`, `position` or `and`, because an expression cannot write it.
- `mathspec` is capped at 0.5.0a2, the newest release the suite passed on.

## v0.1.0a5 (2026-12-17)

### Changed

- Breaking: the PyPSA tool lists `period` in `partial`, and a results layer
  over a multi-period `base` holds the network's periods alone. `build` fills
  a series at the snapshots no row sets from the component's static value.
- `mathspec` is capped at 0.5.0a1, the newest release the suite passed on.
- Reading an attribute whose rows in one layer set different dimensions in
  `partial` ranks only the rows that can meet at one coordinate, found from
  the owner map. It ranked every row of such a layer. Reading four such
  attributes with 15.9 million rows takes 1 CPU second instead of 34.
- Breaking: a read no longer fails on every duplicate row in a layer whose
  rows set different dimensions in `partial`, only on one where two map rows
  meet. `store.commit` and `Workspace.write` still refuse every duplicate, so
  this affects only a layer that another tool wrote, and edits staged in a
  `WorkingRecord` until you commit them.
- Reading an attribute of a `WorkingRecord` computes its owner map once,
  where DuckDB planned it again for each way a row may leave a dimension NULL.
  The read takes about a third less time to plan.

## v0.1.0a4 (2026-12-14)

### Changed

- Breaking: the PyPSA tool writes `snapshot` as a multi-dimension over
  `timestep` for a network without investment periods, as it does over
  `(period, timestep)` for one with them, and writes the `timestep` axis.
  Select and set a snapshot by `timestep=`; `snapshot=` is refused, as for any
  multi-dimension, and rename a PyPSA series' `snapshot` index to `timestep`
  before `set`. A store the PyPSA tool wrote before still builds; export the
  built network again to rewrite it, as
  `PyPSA.to_datarecord(PyPSA.build(old.record), con)` committed as a new root
  (#205).
- `select` keeping labels of a multi-dimension, such as `timestep=` on a
  PyPSA `snapshot`, joins on its fields, so DuckDB filters the attribute's
  rows in the scan as it does for a plain dimension. Selecting half the
  snapshots of 17.5 million rows takes half the time it did.
- Breaking: a dimension in `partial` sets the ownership of an attribute over a
  multi-dimension outside `partial` that has the dimension as a plain field, a
  field with the name of the dimension it draws on. With `snapshot` over
  `period` and `timestep` and `partial = {"entity", "period"}`, a layer owns
  `p` over `snapshot` per entity and period, so a layer that re-solves 2050
  writes 2050's series alone, and a `WorkingRecord` edit at one snapshot
  stages that period's other snapshots and no other period. A schema with an
  attribute over two multi-dimensions that have the same plain field in
  `partial` is refused. An attribute is not owned per a dimension that
  only aliased fields draw on, such as `bus` of `branch` over
  `{bus0: bus, bus1: bus}`. A store whose schema has a plain field in `partial` and its
  multi-dimension outside it, such as `entity` in `partial` with `connection`
  outside it, no longer reads; export it again.

### Fixed

- `UnsupportedRecordError` says which tool cannot build from the record,
  and names what is missing as missing, apart from what is unsupported
  (#214).
- `WorkingRecord.set` aligns a sequence to its one list keyword when a
  property keyword such as `ctype="Generator"` also selects the labels, and
  stages it at each selected label. It counted the selected labels as a
  second list keyword and refused the call. A sequence beside a property
  keyword alone is now refused, where it aligned to the selected labels in
  no declared order.
- A revision whose layer declares an attribute its parent's schema lacks
  reads in a new workspace. The fold raised a `KeyError` for that attribute
  unless the workspace already held a fold of the parent (#209).
- The PyPSA tool takes a type's port names from `pypsa.components.port_table`
  where PyPSA has it, and no longer raises `AttributeError` on such a PyPSA.
- `PyPSA.to_datarecord` refuses a time series whose column names no
  component of its own type, naming the type, the attribute and the columns.
  A column named like another type's component was written onto that
  component, and one naming nothing failed only at the write.
- `PyPSA.build` on a selection narrowed to one period takes about as long as
  on the whole record. `select` holds the labels it keeps in memory, so
  DuckDB no longer parses them again as SQL text for every attribute.
- `PyPSA.build` adds a type's custom columns in the schema's order, the order
  the network held them in, on every call. It took the order from `flags()`,
  which differs from call to call.
- `PyPSA.build` needs about the memory of the series frames it returns,
  rather than several times it. It scatters the rows into each frame batch
  by batch and no longer copies the frame, and DuckDB now hashes the small
  snapshot and column lookups rather than the rows. The full-resolution
  Europe network builds in 11 GB instead of about 40 GB.
- The PyPSA tool's melted series carry an exact row estimate, no longer one
  row per entity, so a join with them hashes the smaller side rather than
  running out of memory on a full-resolution network.

## v0.1.0a3 (2026-12-01)

### Changed

- Breaking: the PyPSA tool writes each GlobalConstraint as a label of the
  dimension `global_constraint`, no longer of `entity`, and `GlobalConstraint`
  leaves `entity.ctype`'s categories. Its `bus`, `type`, `sense`,
  `carrier_attribute` and `investment_period` are properties of
  `global_constraint`, where `bus` refers to `bus` and `investment_period` to
  `period`. `constant` and the result `mu` are attributes over
  `global_constraint`, which is in `partial`. A selection that drops a bus
  drops each global constraint at it, and a selection that drops a period
  drops each global constraint whose `investment_period` names it. A network
  whose global constraint differs by scenario or between collection members
  in `bus`, `sense`, `carrier_attribute` or `investment_period` is refused, as
  for any property. Export a network again to rewrite a record that the PyPSA
  tool wrote before.
- A commit under a parent fills each property column that an axis file the
  layer writes lacks with the parent's values, by label, NULL on a new label.
  Such a column used to read NULL. To set a property to NULL, a source writes
  its column with NULLs. A source's schema still declares every property of
  the parent.

### Fixed

- A GlobalConstraint keeps its `bus` on a round trip through
  `PyPSA.to_datarecord` and `PyPSA.build`, where `build` returned `""` (#162).
- `PyPSA.to_datarecord(n, con, base=record)` declares each property `base`
  declares on a dimension of the network and the network lacks, such as a
  snapshot property another tool added. The store fills its column from
  `base`, where the store used to refuse the export as removing the property.

## v0.1.0a2 (2026-11-24)

### Added

- `select(record, **labels)`, exported beside `settle`, and `Record.select`
  return a `Selection`: a `RecordLike` holding any record at the labels named,
  as xarray's `sel` takes them. One label squeezes its dimension out of the schema,
  its attributes' rows settled along it by the broadcast rule; a list, a slice
  or a partial date string keeps it. Labels of a multi-dimension's field
  narrow its tuples, and labels of a property narrow its subject. A label
  whose property names a dropped label goes, and so does a tuple naming one,
  until nothing more goes. `Selection.select` merges its labels and selects the
  base again, and `Selection.lift` puts the squeezed labels back on rows
  computed over the view. Attributes stay plans on the base's connection.
- `Schema.fields(dim)` maps each field of a dimension to the dimension it draws on, a
  multi-dimension's `over` or a flat dimension's one field, named for itself.
  `Schema.fields_of(attribute)` does so for every dimension the attribute varies
  over: the names `set` and `select` take labels by.
- Properties. The schema has a `properties` section (`PropertySpec`) that
  declares, per dimension or multi-dimension, the values that describe one label. A record
  stores them as columns of `dimensions/<dim>.parquet`.
  A caller names a property as `subject.name`, as in `set("bus.x", ...)` and
  `default_by` keys such as `{"entity.ctype": {...}}`. `Schema.resolve(name)`
  returns the spec of a name, and `Schema.column_type` takes the property's
  subject. A property may share its name with an attribute, a dimension or a
  property of another subject.
- A property declares exactly one of `dtype` and `one_of: <dim>`. A property
  with `one_of` refers to that dimension, and its values are live labels
  of that dimension. `set` and `add` check them, and the writer checks every layer.
  `remove(dim, labels)` fails while such a property still holds a label.
- A property that refers to a dimension with `one_of`, on a subject in
  `partial`, a multi-dimension among them, categorizes the subject. Categories select labels in
  `flags(ctype="Generator")` and in `set("p_max_pu", 0.9, ctype="Generator")`.
  `default_by` gives a default per category. `Schema.categorizing` lists the
  categorizing properties of a subject.
- A dimension of dtype `str` may declare `one_of: [...]`, as in mathspec. Its column
  is an `ENUM` of those labels, and its axis is the list, in order.
- `WorkingRecord` edits any dimension: `add(dim, labels, **properties)`,
  `remove(dim, labels)` and `set(name, value, **labels)`. `set` writes
  attributes and properties, and labels of a property select the labels of its
  subject when `set` is called.
- A multi-dimension broadcasts like any dimension. A NULL in its column means every tuple
  of the multi-dimension, and `partial` may name a multi-dimension.
- `Workspace` holds the DuckDB database and `Store` holds one location. Each
  layer under `layers/<id>/` carries its own `manifest.json`, a `Manifest`
  holding its id, its parent, the full schema it was written under, the files
  it wrote and a `meta` of strings, numbers, booleans, null, and arrays and
  objects of these. The schema's `meta` follows the same rule, except that an
  int, float, bool or None key becomes the string `json.dumps` writes for it,
  so a PyPSA network's `n.meta` keeps its year keys. A float may be
  `inf`, `-inf` or `nan`, written as the bare `Infinity`, `-Infinity` and `NaN`
  of Python's `json`, in either `meta` and in a `default`, so a PyPSA
  network's `n.meta` keeps them. A NumPy integer, float or bool is stored as
  its Python value. Any other value in either `meta` is refused with a
  `TypeError` naming its path, when the claim, commit or schema is made.
  A read opens exactly the files the manifest lists and globs nothing. A
  `Revision` is its location and id: it compares, hashes and serialises as
  them, and reads its ancestry in a new process. `rev.manifest` and
  `rev.meta` answer from the workspace's `revisions` and `schemas` tables,
  which cache each manifest whole. `ws.con` is the cursor of the calling
  thread. The write and edit boundary rejects a relation from another
  connection or thread.
- `Workspace(database, con=..., name=...)` attaches its database as `name`,
  `datarecord` by default, on a connection of its own or on a caller's `con`,
  such as a server's, whose default database it leaves alone. It creates its
  tables there, so a user's file opened as a workspace gets datarecord's
  tables beside its own. `ws.close()` closes its cursors, detaches the
  database, drops its S3 secret `datarecord_s3` from a caller's connection,
  and closes the connection only where it opened it. The secret replaces no
  secret of the caller's, but a caller's secret for all of `s3://` named
  before `datarecord_s3` wins the tie.
- The prefix `_dr_` is reserved: a table or view whose name starts with it, in
  the default database or temp schema of a workspace's connection, may stand
  in for the data datarecord's SQL reads.
- Writing is `store.commit(source, parent=..., meta=...)`, with `parent=None`
  for a new root, and `ws.write(source, uri, meta=...)`.
  `store.claim(parent=, meta=)` hands out a layer id by a create-only
  `claim.json` before any data is written, and `claim.commit(source, meta=...)`
  writes the data into `layers/<id>/` and then the manifest, create-only.
  Until then the layer is pending and no read reaches it. A commit may add
  `meta` keys but not change a claimed one. A child whose schema is not
  `compatible_with` its parent's, or a parent from another store, is refused.
  `store.commit(w)` writes the edits of a `WorkingRecord` as a child of the
  revision it was built over, and refuses one built over anything else,
  naming `ws.write(w, uri)`, which writes the flattened record. Each claim and
  manifest is written once, create-only.
- A `Claim` serialises and pickles as its id, its store's location, parent,
  `meta` and claim time, so a job in another process commits it without a
  read of `claim.json`. `store.claim_from(payload)` rebuilds it on a store
  the caller names, so on that store's workspace and key.
  `Claim.model_validate_json` and an unpickled claim land on
  `Workspace.process()`. The short form of only the id and location still
  completes itself from `claim.json`. A claim's parent may be a pending
  claim, which commits first. `store.claims()` lists the pending layers,
  oldest first, with their `meta`, and `store.revisions(meta={...})` returns
  the revisions whose `meta` contains the given meta, key by key from the top, an
  array containing a given array's elements in any order. A commit compares
  a restated claimed value as JSON, so `1`, `1.0` and `True` differ at any
  depth.
- `store.cleanup(ids=[...])` and `store.cleanup(older_than=timedelta(...))`
  delete pending layers, and refuse an id that is not pending. Nothing else
  deletes.
- A store or standalone directory on `s3://`, through boto3 behind the
  `datarecord[remote]` extra and configured by the AWS environment. Claims and
  manifests are written create-only, and each writer checks its schema
  against its parent's manifest, which never changes, so two writers never
  race.
- `Tool.to_datarecord(model, con)` takes the connection that its frames are
  planned on.
- Removing an entity removes the tuples of each multi-dimension that name it, and the values of
  a tuple go with it. An `add` of the name revives the entity alone. A layer
  that adds a tuple naming a removed label, or removes a label that a tuple
  names, fails at write.
- A layer that changes an axis restates it whole, in order. A label
  is removed where a restatement omits a label that the previous one held,
  and its order is the file's row order. The deepest file for an axis
  is the answer for a node. A `WorkingRecord` stages an edited axis
  whole, copied from the base at its first edit. A materialised node names
  the layer holding each axis's deepest file in `resolved/dimension_owners.parquet`.
- `WorkingRecord.set` checks that each label of an attribute row is on its
  dimension's axis as staged, a multi-dimension's tuple among them. `add` checks that each label of a tuple is on its axis
  as staged, and that a value of a property with `one_of` is a label of that
  dimension as staged. `write_layer` checks every attribute row against the final
  axes of the layer, and every tuple of a multi-dimension against the final axes of
  the dimensions its fields draw on.
  Each check is one DuckDB anti-join.
- A schema is checked at load. A dimension, field or attribute
  name that is not a plain identifier (mathspec's rule: ASCII letters, digits
  and `_`, not starting with a digit), starts with `_`, is a column that datarecord
  writes itself (`value`, `layer_uuid` and others, ignoring case), or differs
  from another name only in case fails with an error that names each offender.
  Based on #26 by @FBumann.
- A manifest with an unknown key fails to load with pydantic's
  `ValidationError`.
- The PyPSA tool declares buses and carriers as dimensions. A bus is a label of
  `bus` and a carrier a label of `carrier`. The properties of `bus` are
  `carrier`, `type`, `x`, `y`, `unit` and `location`, and those of `carrier`
  are `color` and `nice_name`. `v_nom`, `v_mag_pu_*`, `co2_emissions`,
  `max_growth` and `max_relative_growth` are attributes over their dimension.
  `marginal_price`, `v_mag_pu` and `v_ang` are results over `bus`, and
  `build` sets them back. `to_datarecord` adds every
  carrier that a component names and `carrier` does not list, and stores `""`
  as NULL. `verify` reports an entity attached to no bus.
- The PyPSA tool declares the dimension `ctype` with `one_of`, and
  `entity.ctype`, `entity.carrier` and `connection.bus` as properties.
  `partial` is `{"entity", "bus", "port", "scenario", "connection"}`.
- PyPSA SubNetworks are labels of the dimension `sub_network`, without a suffix.
  `sub_network.carrier` refers to `carrier`, and `slack_bus` is a
  property over `sub_network`. A solve that has SubNetworks restates the
  `sub_network` axis, and a solve without them restates it empty where the
  record has SubNetworks. `SubNetwork.obj` is not written, and `build`
  gives each SubNetwork a fresh one, so a built network passes PyPSA's
  topology code and optimises.
- A static column that PyPSA's registry lacks is a property of its type's
  subject if it holds text, such as pypsa-eur's `Bus.country` as
  `bus.country`, or if as an attribute its name would hold two shapes, such as
  a custom `Generator.v_nom`. Any other, such as `Bus.nom_max_onwind_2050`, is
  an attribute over its type's dimension. `build` sets either back on the types
  that carried it. `to_datarecord` refuses a custom property that types of
  one dimension carry with different dtypes. `Requirements.columns` is gone, as no
  custom column clashes any more.
- The PyPSA tool stores per-port results on connections like per-port inputs.
  `p0`, `p1`, `p2` and a one-port type's `p` are one result `p` over the
  `connection` multi-dimension, with a row per `(entity, port)` that keeps the port's
  sign. `q` works the same way. `Link.p` and `Process.p` are `p_internal`, and
  a three-port Link's `p2` is a declared result.
- The PyPSA tool stores a Process's `rate0`, `rate1`, `rate2` as one input
  `rate` over `connection`, static or per snapshot, and `build` puts each row
  back in its port's column. `rate` declares no default, so its ports default
  to `-1` and `1`.
- The PyPSA tool round-trips multi-period networks. `snapshot` is a multi-dimension
  over `(period, timestep)`, PyPSA's own index, so a snapshot keeps its tuple
  whether or not a timestep repeats across periods, and a single-period
  network keeps a `snapshot` dimension of timestamps. `build` restores snapshots,
  investment periods, time series and both weightings.
- The PyPSA tool round-trips snapshot and period weightings:
  `snapshot_weighting_objective`, `_stores` and `_generators` over `snapshot`,
  `period_weighting_objective` and `_years` over `period`, and
  `scenario_weight`.
- The PyPSA tool round-trips a network's shapes. A shape is the property
  `shape_{type}` of the label it outlines, its geometry as WKT: a `Bus` shape
  is `bus.shape_onshore`, and a `component` that is no PyPSA type, such as
  pypsa-eur's `country`, is a dimension of its own whose labels are the shapes'
  `idx`. Such a dimension is no dimension of the record's own, and a network is built
  from no selection squeezing it. A custom text column named like a dimension
  refers to it, so pypsa-eur's `bus.country` is `{one_of: country}`. The CRS
  is `crs` in the schema's `meta`, and `build` restores `n.shapes` in that
  CRS.
  `to_datarecord` refuses a shape without a `component`, `idx` or `type`, two
  sharing `(component, idx, type)`, one naming no member of its PyPSA type, a
  custom column named `shape_...` or like a dimension of a record's rows (`scenario`, `entity`,
  ...) and a custom value naming no label of the dimension it refers to. `build`
  names each shape `"{component} {idx} {type}"`.
- `PyPSA.to_datarecord(n, con, results_only=True, base=record)` writes a solve
  as a thin layer. The layer restates the SubNetworks of `base` and sets
  NULL on the results of `base` that it does not write again. A NULL series
  value on export leaves the component at its static value.
- `PyPSA.build` takes any `RecordLike`, so `PyPSA.build(PyPSA.to_datarecord(n, con))`
  builds the network its committed record does.
- `Record.register(name)` creates DuckDB views of a record's dimensions, properties
  and attributes in the schemas `name.dimensions`, `name.properties` and
  `name.attributes` of the workspace's database, as
  `datarecord.name.dimensions.bus`. Over a `WorkingRecord` they are live and show
  every edit.
  `Workspace.unregister(name)` drops them, and `Workspace.registered()` lists
  them.
- `Record.register(name)` also creates the view `name.owner_map` of the record's
  owner map, with its columns as stored: the dimensions in `partial`,
  `attribute`, `layer_uuid`, and the `varies` and `broadcast` structs and
  `breakpoints` that `flags` aggregates. A SQL client finds which attributes
  have rows for a label without reading a value. Over a `WorkingRecord` the view
  follows every edit, and a staged map row has the `WorkingRecord`'s own layer
  id, which `store.commit` does not keep. DuckDB applies a filter on
  `attribute` or on a dimension in its scan of the map, though over a
  `WorkingRecord` a filter on a dimension reaches only some of the map's scans.
  The view registers at DuckDB's default `max_expression_depth` however many
  attributes the schema declares.
- `WorkingRecord.close()` drops the record's staging tables, as does
  garbage collection once no relation taken from it lives, and
  `with WorkingRecord(base) as w:` closes it on exit.
  A closed record raises `ValueError` on every read and edit. A registration
  of the record keeps the tables until `Workspace.unregister(name)`. The
  workspace keeps its tables out of its database's `main`: a revision's fold in
  `_fold."<id>"` and a `WorkingRecord`'s staging tables in `_staged."<id>"`,
  so `register` refuses these two names. A call's intermediate tables are
  temporary tables of its cursor. A workspace reopened on a file can `unregister` the
  registrations it lists.
- `Record.close()` releases the record's folds, and `with record:` closes it
  on exit. The workspace drops a revision's fold once no open record or
  registration holds it. Each relation a record hands out keeps the record,
  and its tables, alive, as does a relation derived from it by its methods,
  so a chained read stays valid; a caller's own SQL over one does not. A
  closed record raises `ValueError` on every read, and `Revision.record` builds a new one once its
  cached record is closed. `Workspace.registered()` lists the schemas each
  registration `held`, which a reopened workspace holds for it again.
- `PyPSACollection`, a tool wrapping `PyPSA`, writes and builds a
  `pypsa.NetworkCollection`, each member through `PyPSA`, as a full export or
  as results over `base`. The collection's dimension is the name of its one index
  level. Over `period` it is a myopic solve, written as the one network
  holding every member's period, whose static values must agree among the
  members holding the entity active, and `build` gives one multi-period
  network per period, `record.select(period=[p])`. An asset a later member
  lacks retires there, its `lifetime` ending at the first period lacking it,
  and one held again after a gap is refused. Over any other name, a dimension of
  the record's own, that dimension is added to the schema and to `partial`, an
  attribute whose values differ across the members varies over it, and one
  whose values agree is written once, as declared; `build` gives one network
  per label, `record.select(dim=label)`.
  A dimension the PyPSA schema declares, `scenario` included, is refused: a
  stochastic network is written by `PyPSA`. Members hold one set of
  snapshots, components and custom columns per type, their axes are one
  union in one order, checked with their properties, which must agree,
  before any attribute, and every check runs when `to_datarecord` is
  called. `build` takes the record's dimension of its own, else `period`, and
  `verify` reports what any member, narrowed on its own, lacks, and each
  dimension of its own of a record declaring more than one in
  `Requirements.unsupported_dimensions`, a new field for dimensions a tool has no place
  for; `Requirements` merge with `|`. A record has at most one dimension of its
  own: a collection over another is refused over a `base` that has one.
  `PyPSA` builds no record with a dimension of its own, `verify` reporting it in
  `unsupported_dimensions`, and refuses to write results over one.
- A collection's results over a `base` holding labels of its dimension the
  collection lacks write every result at each member's label and leave the
  dimension's axis and the SubNetworks to `base`. Over a `base` holding the dimension,
  each member restates its series at its own label alone. A network built
  from the selection at one label of the dimension,
  `record.select(weather_year=2013)`, writes its results over that selection
  as that member.
- `PyPSA.build` and `PyPSA.verify` take a selection, `record.select(...)`, as
  any `RecordLike`. One label of `period`, `scenario` or a dimension of the record's
  own squeezes the dimension: a single-period network indexed by its timesteps
  holding the entities active in that period, a global constraint for
  another period dropped, a deterministic network, or the member of a
  collection at that label. A list keeps the dimension, renormalising the kept
  scenarios' weights, and a list of periods holds the entities active in at
  least one of them. On top of the selection, a period left without
  snapshots goes, and an entity attached to a dropped bus. A selection
  squeezing any other dimension, such as `snapshot`, `timestep` or `bus`, or
  holding no snapshot, is refused. A network's results are written over the
  selection it was built from, `base=view`, and lifted back to the labels it
  squeezes.
- `Workspace(credentials=S3Credentials(...))` reaches S3 with a key passed in
  rather than the AWS environment's: an access key id, a secret, a session
  token, an endpoint, a region (`eu-central-1` by default) and a URL
  style. The workspace builds its
  boto3 client and DuckDB's secret, with `PROVIDER config`, from the same
  `S3Credentials`, whose `repr` leaves out the secret and the token.
  `Workspace.set_credentials` replaces both on a live workspace, so open
  records and registered views read with the new key, and `None` returns to
  the AWS environment. Where that holds no key either, the workspace reaches
  S3 anonymously, with unsigned requests from boto3 and DuckDB alike, so it
  reads a bucket open to anyone.
  Only one workspace per DuckDB connection may reach S3, since DuckDB's
  secrets belong to the whole connection: the first `s3://` URI of a
  second one raises `duckdb.InvalidInputException`.
- `Claim.commit(source, credentials=S3Credentials(...))` writes the layer
  with a key for `layers/<id>/` alone. During the commit, datarecord reaches
  every key under the layer with it, through boto3 and through a DuckDB
  secret scoped to the layer, and reads the ancestors with the workspace's
  key, or anonymously where the workspace has none. The [store reference](https://energy-models.github.io/datarecord/reference/store/#a-commit-with-a-key-for-its-layer)
  lists the S3 actions each key needs.
- `tests/settle_cases.json` lists cases of `settle`: rows as DuckDB types,
  labels, `filter`, and the rows `settle` returns or the error it raises. A
  reader that settles rows in its own SQL runs them against its port, fetched
  from the repository at a release tag. The
  [record reference](https://energy-models.github.io/datarecord/reference/record/#cases-for-a-port)
  sets the format.
- `Record.prepare()` creates and commits a record's shared fold tables, so
  later reads are safe inside a transaction that may roll back.

### Changed

- datarecord depends on the released mathspec 0.5.0a1 from PyPI, in place of
  a pinned git commit.
- Breaking: the PyPSA tool keys `connection` by `(entity, port)`, where the
  port is PyPSA's number in `bus0`, `bus1`, ... and a one-port type's `bus` is
  port 0. The bus is the property `connection.bus`, and the dimension `role` and the
  property `connection.role` are gone. A Link with `bus0` and `bus1` at one bus
  keeps both ports and their efficiencies, where it lost one silently (#95).
  `remove("bus", ...)` refuses a bus that a connection is at, so remove those
  connections first. `build` leaves out a value at a port PyPSA has no column
  of it for, such as a Link's `efficiency` at port 0, and `verify` reports a
  `bus` at a port its type lacks, such as a one-port type's at a port but 0,
  in `unsupported_values`. Export a network again to rewrite a record that the
  PyPSA tool wrote before.
- A record finds its frozen layers' owner map once per thread rather than
  once per attribute read. So `register` asks DuckDB's catalog once rather
  than twice per attribute.
- Breaking: a read that would create a record's shared tables, its frozen
  axes and its owner map, raises `duckdb.TransactionException` while `ws.con`
  holds an open transaction, whose rollback would drop them. Call
  `Record.prepare()` first.
- A `WorkingRecord`'s `name.owner_map` view folds the staged layer onto the
  base's map once per shape rather than once per attribute. Its plan is a
  few folds instead of one per attribute, which DuckDB optimises in a
  fraction of the time. A filter on `attribute` still reaches every scan of
  the base's map, and one on a dimension now reaches all but one scan per
  shape over two or more dimensions in `partial`.
- A `WorkingRecord` builds the labels each staged restatement removes once per
  thread rather than once per attribute whose owner map it folds. So
  `register` binds that anti-join once per dimension, not once per attribute.
- A `WorkingRecord` drops a staged row of a removed label by joining the row
  to every staged axis, then filtering and projecting once, rather than with a
  join, a filter and a projection per dimension.
- A record builds the read of an attribute once per plan and set of column
  types, over the rows and map rows of the first attribute it reads, and
  writes each later attribute's own rows and map rows into that SQL text where
  the first one's were. Before, it built every attribute's read step by step,
  and DuckDB bound each step.
  `record.attributes[name]` and the registered view are that text, bound once.
  The workspace keeps that text for every thread and every record whose plan
  and column types agree. A frozen record keeps its fold per thread, and an
  attribute no layer holds gets the text of an empty view, kept per set of
  column types.
- A record folds its frozen layers' owner map in groups of attributes held by
  the same layers, so a layer folds onto the rows of the attributes it holds
  alone, and no layer's fold is copied before the next folds onto it. The rows
  of an attribute only the first layer holds go into the shared table without
  a temporary copy. A frozen layer's rows are checked for covering a parent
  row only at the patterns they name. On a three-layer Europe stack this cuts
  `register` of a committed revision from 3.6 s to 3.1 s and its peak memory
  by a quarter.
- Breaking: on S3, a `403` no longer counts as a missing key. Every call of
  `RemoteFiles` the server answers with `403` raises `PermissionError` naming
  the key or prefix, as does a `delete` whose every failed key is
  `AccessDenied`. So `Store.revision`, `revisions`, `claims` and `cleanup`
  under a token scoped elsewhere raise rather than see no data, and `cleanup`
  deletes nothing after a denied read. A caller needs `s3:ListBucket` on the
  store's prefix. Without it S3 refuses the listing of `layers/`, so
  `revisions`, `claims` and `cleanup` always raise, and answers `403` for
  every absent key, such as a never-materialised revision's owner map, so
  folding such a revision raises too.
- `WorkingRecord.set(name, value, **labels)` takes labels as `select` does.
  It accepts the same names as before.
- Breaking: `Schema.broadcast_dims` and `Schema.dims` are gone.
  `Schema.dimensions` is the one ordered list of dimensions, and `Schema.flat_dimensions`
  lists the dimensions that are not multi-dimensions. `Schema.coordinates_of` is now
  `Schema.dimensions_of`.
- Breaking: every dimension order is the schema's declaration order: the fields of
  the `varies` and `broadcast` structs, the owner map's index and the columns
  of an attribute file, which put the multi-dimensions first.
- Breaking: the public names and paths spelled `dims` take mathspec's
  `dimensions`. `RecordLike.dims` is `dimensions`, on a `Record`, a
  `Selection` and a `WorkingRecord` too, and its registered views sit in
  `name.dimensions`. `Requirements.dims` and `unsupported_dims`,
  `LayerFiles.dims` and, on `Schema`, `multi_dims`, `multi_dims_of`,
  `partial_dims` and `one_of_dims` end in `dimensions` instead, and `check_multi_dim_columns` is `check_multi_dimension_columns`. A
  layer's axis files sit under `dimensions/`, not `dims/`, and a materialised
  node's `resolved/dim_owners.parquet` is `resolved/dimension_owners.parquet`,
  with its column `dim` now `dimension`, so a store written before does not
  read. `Store.dim_owners_uri` is `dimension_owners_uri`. An attribute still
  lists its dimensions under `dims`.
- The pages, docstrings and error messages take mathspec's words. A named
  part of a multi-dimension's tuple, such as `bus` of `connection`, is a field. A
  coordinate is one label on each dimension of an attribute, such as `(gas, high)`,
  which the pages called a point.
- Breaking: the workspace's database is never a cursor's default, so SQL
  names its tables and registered views in full, `datarecord.main.registered`
  or `datarecord.edit.dimensions.bus`, or runs `USE datarecord` once on its own
  connection and writes `registered` or `edit.dimensions.bus`; `ws.registered()`
  reads the table.
- Breaking: the schema models (`Schema`, `Dimension`, `AttributeSpec`,
  `PropertySpec`) are frozen; derive a changed one with
  `model_copy(update=...)`. `Schema.digest` is the sha256 of its manifest JSON.
- Breaking: `RecordLike` declares `con`, the connection its relations are
  planned on; a hand-written `RecordLike` adds it.
- `WorkingRecord` over a `RecordLike` that is no `Record` raises a `TypeError`
  naming the fix, `WorkingRecord(ws.write(source, uri))`.
- Breaking: the PyPSA dialect declares every component attribute over
  `scenario`, except those PyPSA keeps the same in every scenario
  (`*_nom_extendable`, `*_nom_opt`, `committable`, `lifetime`, ...), so a
  static `p_nom` that differs per scenario round-trips (#28). A keyed
  `set("p_nom", {...})` is then open in `entity` and `scenario`; pass the
  labels as `entity=[...]` or as a series indexed by `entity`.

- A workspace validates each distinct schema once. Revisions sharing a schema
  hand out one `Schema` object, so reading a long lineage no longer re-runs the
  schema's checks per layer. A `Schema` obtained from a revision is shared:
  copy it before changing it.
- A materialised node no longer copies its axes into `resolved/dims/`.
  `resolved/dimension_owners.parquet` names, per dimension, the layer whose
  `dimensions/<dim>.parquet` is the deepest at or below the node, and a read opens
  that file. Its `has_dead` column says which dimensions have dead labels in
  `resolved/dead/`, so a read opens those by name and lists no directory.
  `Store.dimension_owners_uri(id)` is where it lives. A node materialised
  before holds no such file and fails the read: delete its `resolved/` and
  materialise it again.
- datarecord requires DuckDB 2.0. A relation it returns is a DuckDB 2.0
  relation: it re-runs on every fetch and has no `fetchone()`.
- `duckdb` is capped at 2.0.0, the newest release the suite passed on.

- The PyPSA tool melts a time series one entity at a time, so a parquet row
  group holds few entity names and encodes them by dictionary. The
  `p_max_pu` file of an 80,000-generator hourly network shrinks from 4.7 GB to
  2.3 GB.

- Every parquet file datarecord writes is zstd-compressed parquet v2, with a
  row group's dictionary capped at 4 KB, so a series' snapshots are
  delta-encoded and its values byte-stream-split. That `p_max_pu` file comes
  to 406 MB. Attribute files are written without keeping row order, so writing
  a long series no longer spills tens of GB; dimension files keep theirs, which is
  the axis order.

- The `pypsa` extra requires PyPSA 1.4.
- `PyPSA.to_datarecord` takes `base` on a full export too, and drops the
  `ValueError` for `base` without `results_only`. Over `base` a static value
  is left out only where it repeats `base`'s value, else the default, so a
  value set back to PyPSA's default over a parent holding another is written
  and no longer lets the parent's show through. A series, a weighting among
  them, repeating `base`'s at every snapshot is left out too, one differing
  anywhere written whole, and an input at a port or a custom column is
  compared with `base`'s, so the layer holds what changed rather than every
  series.

- Groups are multi-dimensions. A dimension declared under `dimensions` with
  `over`, and neither `dtype` nor `one_of`, is a multi-dimension: its labels are
  tuples of other dimensions' labels, carried as one struct column named for it.
  Its table is `dimensions/<multi-dim>.parquet`, keyed by that column with its
  properties beside it; `groups/` and `resolved/groups/` are gone, so every
  record with a group is written again. `record.dimensions["connection"]` is the
  struct column alone and `record.properties["connection"]` adds its
  properties, such as the PyPSA tool's `connection.bus`.
  `add` and `remove` take a multi-dimension's tuples as a frame holding its struct
  column, so `add("connection", record.dimensions["connection"])` round-trips, or
  one with a column per field instead, or as a list of mappings from
  field to label.
  Over `(entity, bus)`, `connection.bus` names a field wherever
  `subject.name` stands, and `set` refuses it. No property refers to one. New on `Schema`: `multi_dimensions`, `over`, `multi_dimensions_of`,
  `check_multi_dimension_columns` and `field_over`. The PyPSA tool declares `connection` under `dimensions`.
- A dimension with `one_of` has its axis derived from the list: `record.dimensions["ctype"]`
  is the list, and no `dimensions/<dim>.parquet` is written or read for it, nor is
  it named in `resolved/dimension_owners.parquet`. The writer refuses a `LayerData`
  handing one over, a read refuses a layer holding one, and a `RecordLike`'s
  axis of it is dropped where it is the list, same labels in the same order,
  and refused otherwise, naming a NULL, a repeated, missing or extra label, or
  else the order.
  `add` and `remove` on it are refused, and a property declared on it is
  refused at load. A record carrying such a file is written again. New on
  `Schema`: `one_of_dimensions`; `Schema.require_listed` is `require_one_of`. The
  PyPSA tool no longer writes the `ctype` axis.
- A multi-dimension in `partial` is categorized by a property that refers to a dimension
  with `one_of`, as a dimension is: a property `connection.kind` referring to a dimension
  `kind` categorizes `connection`, so a `default_by` keyed `connection.kind`
  loads, `Schema.categorizing("connection")` lists `kind`, and
  `flags(kind="output")`, `default_for(name, kind="output")` and
  `set(..., kind="output")` select by it. A category picks the tuples of
  an attribute over `connection`, narrowed by labels of a field, and of a
  property of it: `set("connection.note", v, kind="output")` patches the
  output connections, as `set("entity.note", v, ctype="Generator")` does
  the generators, and `ctype="Link"` on it the connections of links.
- The design pages are grouped by topic: the data model, layers, using a
  record, storage, frameworks and the package. Each old design page URL
  redirects to its new page. The usage pages are organised by task, and the
  API reference uses the design section names.
- An attribute over a multi-dimension carries it as one struct column named for it,
  holding its fields, such as `connection STRUCT(entity, bus)`. Its
  table is keyed by that column, and `dimensions/connection.parquet` holds it with
  the multi-dimension's properties. The PyPSA tool declares no `bus` attribute: a
  port's bus is the property `connection.bus`.
- The dimensions that a multi-dimension draws on broadcast. A per-bus value with
  `bus = NULL` holds for every bus, and `bus` must be in `partial` to patch one
  bus at a time. `WorkingRecord.set` still takes `bus=`. Listing a multi-dimension
  next to a dimension that one of its fields is named for, as in
  `dims={"connection", "bus"}`, is an error.
- `entity` is an ordinary dimension. It broadcasts, and it must be in `partial` to
  be patched or categorized per label. `entity_type` is `entity.ctype`.
- An attribute's rows cover every label of the dimensions it is indexed over,
  whatever the categories of the labels. A NULL in a categorized dimension's column
  covers every label. `flags(**categories)` holds every attribute with a row
  that covers a
  matching label. The PyPSA tool keeps the per-type vocabulary. `build`
  leaves out a value that its type does not take and reports it in
  `Requirements.ignored`, and `to_datarecord` records custom entity columns
  per type in the schema's `meta`.
- Every layer holds its attributes in one `attributes/` directory, and a
  result inherits through layers like any attribute. The PyPSA tool declares
  its outputs as attributes, and `build` copies them.
- `record.dimensions`, `properties` and `attributes` return
  `DuckDBPyRelation`s. `Frames` and `LazyFrames` are now `Relations` and
  `LazyRelations`. `set`, `add` and the writer take a relation or a
  pandas, polars or arrow frame, which DuckDB reads with its own scanner.
  They refuse timestamps with a time zone and cast a column only to a wider
  type of its kind. A dtype is mathspec's: `float`, `int`, `bool`, `str` or
  `datetime`.
- The owner map's index is the `partial` dimensions plus `attribute`. Along a dimension
  outside `partial`, a layer that patches one
  connection's value restates every connection's. The PyPSA tool declares
  `partial` so that it keeps per-connection ownership.
  `Schema.input_key` is `Schema.owner_map_index`, `Schema.input_columns` is
  `Schema.owner_map_columns`, and `Requirements.unsupported_keys` is
  `Requirements.unsupported_partial`, the `partial` dimensions a tool cannot honour.
- A `Record` is constructed from `revision_id`, `sources` and `workspace`, and
  reads under its last source's schema. A caller reads it through its
  mappings: `rev.record.sources`, `dimensions[dim]`, `properties[dim]` and
  `attributes[name]`. `attributes[name]` raises `KeyError` for an undeclared
  attribute.
- `PyPSA.build` raises `TypeError` for a `RecordLike` that is not a `Record`.
  `Schema.long_columns_for` and `Schema.dimensions_of` raise `KeyError` for an
  attribute that the schema does not declare.
- `LayerData` declares no `frozen`, and its `axes()` and
  `attributes()` return `set[str]`. A whole `Record` reaches the writer
  through the adapter for a `RecordLike`.
- The modules live in the subpackages `datarecord.schema`, `datarecord.resolve`
  and `datarecord.store`. `datarecord.record` is `datarecord.protocols`,
  `datarecord.files` is `datarecord.store.files`, and
  `datarecord.layered.categories` is `datarecord.schema.categories`. The
  dtype helpers moved from `datarecord.duck` to `datarecord.schema.dtypes`.
  Every public name imports from `datarecord`.
- A `WorkingRecord` folds its staged layer onto the folded axes and
  removed labels of its base, which the workspace keeps as tables. Folding the
  staged edits opens no file of the base.
- A label that one layer removes and a later layer adds again
  takes its place where it is added again, in a working record, a written
  record and a materialised node.
- A label held twice in a `dimensions/` file, and a column that is
  neither the dimension's own nor a declared property of its subject, fail at read.
  `write_layer` refuses a restatement that orders the labels of its parent
  differently.
- A reference to a removed label in a multi-dimension's tuple or a property is checked in
  every subject that a layer restates, whole. A reference that an ancestor
  left dangling fails the next layer that restates its subject.
- A layer's id is its manifest's. A standalone directory is one layer with
  no parent, and `ws.at` refuses a manifest naming one, a layer of a tree
  being read alone through `store.layer(id)`.
- A value over a dimension outside `partial` at a removed label is
  dropped at read, including the per-bus values of a removed `bus` label. A
  materialised node keeps the removed labels in `resolved/dead/`.
- `attributes[name]` returns the owned rows as written. A NULL in a dimension's
  column stays NULL, rows of two layers may cover one coordinate, and the row order
  is unspecified. A consumer settles each coordinate by the broadcast rule,
  the row setting every dimension the others there set winning. The owner map holds
  each layer's map rows as written, plus one row setting the dimensions of both wherever
  a deeper layer's row crosses a parent's, so it grows with the rows layers
  write rather than with the labels a broadcast covers.
- A deeper layer owns only the coordinates its rows cover. A shallower row
  keeps every coordinate that no more specific row covers.
- A label removed and added again takes every broadcast covering it, written
  before or after the removal, and no row at it below the removal.
- `flags()` counts a broadcast that more specific rows shadow at every label,
  and reports in `varies` and `broadcast` only the dimensions an attribute uses.
- `WorkingRecord.set` writes a row that leaves a dimension outside `partial` NULL
  out along the labels a parent row sets there. The fold refuses a layer
  written otherwise that leaves such a crossing, naming the layer, the
  attribute, the dimension and the labels the two rows share.
- The writer refuses a `dimensions/` file of a dimension that the schema does not declare,
  as it refuses an undeclared attribute. A descendant declaring the dimension would
  read its labels.
- The writer accepts two rows that each set a dimension the other leaves NULL
  where a row setting the dimensions of both is there, so `ws.write(w, uri)` writes a record of
  several layers. A `set` staging two rows that cross with no row setting
  the dimensions of both is refused.
- The fold reads each layer under the schema in its own manifest. Where a
  deeper layer's schema is wider, the map folded so far, materialised or not,
  is extended to it, so a materialised node keeps counting after a descendant
  adds a dimension to `partial`, and a workspace holds one fold table per node,
  `owner_map_<id>`. A layer that restates a map row along a dimension outside `partial`
  and omits a label its parent held there deletes that value, and a later
  widening of `partial` no longer brings it back.
- The fold of a layer onto the map below it is one query whose joins its
  schema fixes, whatever sets of dimensions its rows set (`fold_layer`, replacing
  `fold_attributes`). A frozen layer leaving a dimension outside `partial` unfilled
  is refused when a workspace first folds it, not on every read.
- Every `Record` lists every dimension, property subject and attribute its schema
  declares, a typed empty relation where no layer holds a row, rather than
  raising `KeyError`.
- A relation of a `WorkingRecord` is planned without reading a staged row,
  only the frozen layers' rows, so one built before an edit reads it. Every staging table exists
  from the start, an axis holding a copy of the base's, and `rollback()`
  empties them rather than dropping them. Each edit runs in one transaction,
  which also refreshes the staged owner-map rows the fold, `flags()` and the
  write read.
- A `set` whose row crosses a staged row, with no staged row setting the dimensions
  of both, also stages the row setting the dimensions of both with its value: the later edit wins where the
  two meet, rather than the read failing.
- The edits of a `WorkingRecord` restate an axis only where it differs from
  the base's, and write no attribute without rows.
- A fold starts from the deepest proper ancestor whose fold is materialised
  or already held by the workspace, so a record opened on a child after a
  commit folds only the child's layer.
- A `Record` builds the axes of its frozen layers once per thread rather
  than on every relation it reads, about halving a warm read of a deep
  record. A write checks a new layer's axes against its parent's fold.
- The cold fold of a deep record's owner map takes about a third of the
  time: each layer's owner rows, the parent rows they leave and the pairs
  the check reads are each built once, the crossing pairs are taken from the
  check's, unions bind once per arm, the parts of the plan a schema fixes are
  built once per schema, and a layer's flags test only the attributes it
  holds.
  `Revision.materialise` writes the fold its workspace already holds rather
  than folding again.
- The fold runs once per shape, the set of dimensions an attribute is over
  under the layer's schema, so each step tests a constant per dimension
  rather than the row's attribute against lists of names. The cold fold of a
  revision with 1.2 billion attribute rows takes 6 seconds rather than about
  five and a half minutes. A layer whose schema changes an attribute's shape
  moves its map rows to the new shape. `LayerSource.all_attributes` is gone.
  `LayerSource.rows(names)` hands over several attributes' rows as one
  relation, which a file layer reads in one scan per shape.
- Breaking: `resolved/owner_map.parquet` has a column `_shape`, each row's
  attribute's dimensions under the revision's schema as a bitmask, and is
  grouped by it, so a fold starting from a materialised revision reads the map
  one shape at a time by that column. A revision materialised before fails
  the read: delete its `resolved/` and materialise it again.
- Breaking: a `manifest.json` listing an attribute file its schema does not
  declare is refused when read, naming the layer and the files, where the
  fold read the attribute as over every dimension.
- A layer writes `owner_map_rows.parquet`, its owner-map rows of each shape
  in which a row names a dimension outside `partial`, and its manifest's
  `files.owner_map_rows` lists those shapes' `_shape`, ascending. A fold reads
  those shapes' rows from the file rather than aggregating the attribute
  files, and aggregates the rest, and every shape of a layer without the
  file, as before. With the file, the cold fold of the revision with 1.2
  billion attribute rows takes under a second. A manifest listing a shape no
  attribute file it lists has, or listing them out of order, is refused when
  read.
  `LayerSource.owner_map_rows` takes a shape and the names of its attributes.
- The workspace's `revisions` table carries `files.owner_map_rows`. A
  workspace database made before lacks it, so its folds aggregate every
  shape: delete it, it is a cache, to read the file.
- A write builds each attribute and axis carrying a multi-dimension once. It checks
  for a tuple with some fields NULL on the file it wrote, not on the source.
- An edit inside a transaction the caller holds open on the same cursor is
  refused with a `TransactionException` that says so, since an edit runs in
  its own transaction.
- `Attr.resolve` and `Schema.resolve` take `labels` and `flags`, and settle
  each source by the broadcast rule over `labels` before a rename or a
  computation. `settle(rel, labels, flags)`, exported from `datarecord`, does
  the same for one relation, dropping rows at a label outside `labels`.
- A failed write, local or remote, leaves its files in the pending layer
  rather than staging them locally and renaming the directory into place.
- DuckDB applies a filter on a dimension in `partial` of
  `record.attributes[name]`, and so of its registered view, as in
  `WHERE entity = 'gas'`, in its scan of the layer files, and reads only the
  row groups whose statistics admit the label. On a multi-dimension, a filter
  on a field such as `connection.entity` prunes row groups, and one on the
  whole struct column does not. An attribute view plans more branches, one
  per dimension in `partial` a row may leave NULL first and one more. A
  ranked view plans them once too and splits the rows it ranks from the rest
  after the join. Registering a `WorkingRecord`, whose staged rows may store
  any dimension either way, and planning a query on its views cost more.

### Removed

- Breaking: `PinnedRecord` is gone. A write reads a `WorkingRecord` through
  its per-attribute plans directly.
- `Group`, the schema's `groups` section, `Schema.groups`,
  `Schema.group_columns`, `Schema.group_type`, `Schema.groups_of`,
  `Schema.group_key`, `Schema.check_group_columns`,
  `RecordLike.groups`, `LayerData.groups()` and `LayerData.group()`,
  `WorkingRecord.add_group` and `WorkingRecord.remove_group`.
- `set` takes no expression. Compute the new values from `attributes[name]`
  and `set` the frame.
- `Dimension.within` is gone. Every axis is keyed by its label alone, with
  labels unique across the dimension. A nested dimension is a property with `one_of` on
  the parent dimension, such as `snapshot.period` with `one_of: period`. `add`
  takes no parent keys, and `Schema.axis_key` is gone.
- Traits are gone: `Trait`, `Schema.traits`, `Schema.attributes_for` and
  `Schema.properties_for`.
- `Schema.results`, `Record.outputs`, `Kind`, `set(..., kind=...)` and
  `Tool.results` are gone.
- narwhals is not a dependency. `Frames` and `LazyFrames` are replaced as
  listed under Changed.
- `Resolver` and `Revision.resolver` are gone, with `with_source`, `inputs`
  and the enumerators `axes()`, `groups()` and `attributes()` of the resolver.
- `write_record`, `Revision.create`, the source-less `Revision.child()`,
  `NewChild`, `Directory`, `commit`, `connect`, `layer_dir`,
  `DATARECORD_BASE_URI`, the process default connection and `on_connection`
  are gone. `Record.at` takes a workspace.
- `Schema.membership_keys`, `Schema.group_coordinates`,
  `Group.coordinates`, `WorkingRecord.set`'s `indexed_by`, `entity_types` and
  the `entity_type` dimension with its member files are gone.
- `store.root`, `rev.child`, `Schema.id`, the store's one `manifest.json`
  with its compare-and-swap, and the `revisions/` tree are gone, as is the
  local staging directory of a write. A store written before has no layer
  manifests, so it is unreadable and is written again.

### Fixed

- A workspace reaching a self-hosted S3 server with `AWS_ENDPOINT_URL` sets
  up DuckDB from the AWS SDK's default credential chain, as boto3 does. On
  DuckDB 2.0 its former chain, `env;config`, failed with "no profile
  'default' found in config file" wherever `~/.aws/config` held no such
  profile, even with the key in the environment or `~/.aws/credentials`.
- On S3, a directory exists by a key under it alone. On SeaweedFS, which keeps
  the directory a cleanup emptied, `cleanup(ids=...)` naming that layer again
  raises `ValueError` before it deletes anything, rather than deleting the
  other layers named and then failing with `FileNotFoundError`, and
  `Workspace.write` to a URI whose keys were all deleted no longer refuses it.
- `PyPSA.build` refuses a record whose rows of an attribute hold several
  labels of a dimension PyPSA's registry declares it without, such as a generator's
  `marginal_cost` over `period` in a multi-period record, rather than keeping
  one label's value, and `PyPSA.verify` reports the attribute in
  `Requirements.unsupported_values`. The view at one label,
  `record.select(period=[2030])`, builds, as `PyPSACollection` builds each
  period. `Requirements.describe` lists the field as unsupported values.
- `PyPSA.build` settles an attribute's rows over every dimension but `snapshot` that
  the record holds one label of, not only over `entity`, `scenario` and
  `connection`. In `record.select(period=[2030])`, a generator with a row at
  2030 and one leaving `period` NULL holds the 2030 value once, rather than
  both.
- Reading a property's default keeps the rows in their order. A relation
  filtered by several `IN (SELECT …)` subqueries no longer comes back
  reordered.
- The PyPSA tool keeps a network's own line and transformer types. A
  `LineType` or `TransformerType` that PyPSA's standard library does not name
  is a label of the dimension `line_type` or `transformer_type`, every column of it
  a property, and `build` adds it to the library. A
  PyPSA-Earth network, whose lines use its own `ZM_330kV_bison_2bundle`, no
  longer builds back with lines that reference a missing type. As in PyPSA's
  netCDF export, a library row the network has changed is not written.
- A results layer writes a series at the network's snapshots alone,
  restating `base`'s values at the others, and over a multi-period `base` a
  result over no snapshot, such as `p_nom_opt`, for the entities active in
  the network's periods alone, so `base`'s results stand at every period,
  snapshot and entity the network does not hold. Writing one period's solve
  after another's no longer zeroes the earlier period's dispatch and
  capacities, and the write no longer builds `base` first. The network may
  carry any of `base`'s investment periods, or none where it is written over
  the selection at one period it was built from; one carrying fewer than all
  is written with `results_only=True`, and one holding a snapshot, bus or
  entity `base` lacks is refused at the call.
- The PyPSA tool declares a custom column of dtype `object` by its non-null
  values, so a column of bools, ints or floats holding a NaN, numpy scalars
  among them, is written as `bool`, `int` or `float` rather than failing as
  `str`, and one of mixed types is written as text.
- A results layer restates as NULL only `base`'s results at the scenarios,
  buses, entities and connections the network holds, so a re-solve of a
  selection keeps every other label's results. A result over no `scenario`,
  such as `p_nom_opt`, is one value across every scenario, so a re-solve of
  fewer scenarios than the record holds is refused rather than written for
  every scenario beside the others' joint solve. A re-solve of fewer buses
  or entities than `base` leaves `base`'s SubNetworks, since it numbers its
  own over the selection alone. The results of a deterministic network over
  a `base` holding scenarios are refused rather than written over every
  scenario.
- `PyPSA.build` of a stochastic record indexes `n.shapes` by
  `(scenario, name)`, as PyPSA indexes every other component.
- A results layer writing a result equal in every scenario once, with a NULL
  `scenario`, no longer restates `base`'s rows of it at each scenario as
  NULL, which hid the new value at every scenario.
- `PyPSA.to_datarecord` refuses a stochastic network whose scenarios hold
  different values of a property, such as a custom text column, rather than
  writing the first scenario's.
- The writer's check that no coordinate of a file is held twice groups 64-bit
  hashes in passes of at most 100 million rows, so a file of hundreds of
  millions of rows is checked in bounded memory and spill.
- A pointwise `set` leaving one of two dimensions outside `partial` NULL keeps the
  rest of the series.
- A broadcast covers every label the record holds, including one added below
  a materialised revision or staged in a `WorkingRecord`, so materialising
  changes no answer.
- `set` refuses a frame column that the schema does not declare for the
  attribute, and names the column and the columns it takes.
- A later `set` replaces the rows of an earlier one that it covers. A row is
  covered where the later row, on each dimension, sets the same label or leaves it
  NULL, including labels that a property or a multi-dimension's fields
  select.
  `set("p_nom", 0.9, entity=["a"])` and then `set("p_nom", 0.95)` reads 0.95
  at `a`. The other order keeps both rows, and `a` reads 0.9.
- Within one layer the more specific row wins, so a layer that holds a default
  and its exception, such as `set("p_nom", 0.95)` and then
  `set("p_nom", 0.9, entity=["a"])`, reads one value at each coordinate. A
  row that sets a dimension is more specific than a row that leaves that dimension NULL.
  Two rows that cover one coordinate, where each sets a dimension that the other
  leaves NULL, fail at write and at read, naming the attribute and
  the coordinate.
- A layer with two rows of one attribute that set the same labels at one
  breakpoint fails at write and at read, naming the attribute and the
  coordinate.
- The writer casts every column to its declared dtype, as `set` does. An
  attribute's `value` is stored as its dtype, and an integer column under a
  `float` attribute is `DOUBLE`. A column of a type that does not fit its
  dtype, such as a string for a `datetime` dimension or a `float` property, fails
  with the attribute, property or dimension and its dtype named. A column that holds
  only NULLs passes as the NULL of its declared type, in `set` and `add` as
  well. The PyPSA tool's static rows keep an integer `snapshot`.
- A label of a type that does not fit its dimension's dtype fails with the dimension and
  its dtype named. This covers a series index, mapping keys, a label given
  to `set`, one given for a multi-dimension's field, the labels of `add` and `remove`,
  and a value of a property that refers to a dimension.
  `snapshot="2030-01-01"` on a `datetime` dimension is refused.
- `add` checks that a property value is a label of its dimension, and its error
  says to use one of the labels where the dimension has `one_of`.
- Removing an entity drops the values at every tuple that holds it, in any
  field. A `contract` over `(from, to)` loses its values when either party is
  removed, and `flags(ctype)` counts such a row for the type of each party.
- `materialise()` writes `owner_map/inputs.parquet` last and each file through
  a temporary name, so a node reads as materialised only when its resolved
  files are complete.
- A map materialised under a parent's schema reads under a child's wider one.
- An attribute whose `dims` gained a dimension reads its earlier rows, NULL along
  it, where that dimension is in `partial` too. `flags()` reports such rows as
  broadcast along the gained dimension, whether it is in `partial` or not, and
  whether or not the schema declared it before.
- Reading an attribute over a `partial` dimension scales linearly with the length of
  that dimension. Folding the owner map no longer compares every row with every
  label of the dimension's axis, so the first read of a record with long series is
  linear.
- A record whose layers are all written scans its owner map once for the
  layers that own each attribute.
- A pickled `Revision` unpickles through `Workspace.process()` and reads its
  ancestry, and pickles after `.record` was read.
- A standalone record's `manifest.json` carries an `id` that `ws.write` mints,
  and the workspace keys its folds by that id. A record deleted and written
  again at one URI, or one relative path read from another working directory,
  reads its own folds. `ws.at` resolves a local path as `ws.store` does and
  refuses a manifest without an id.
- `ws.write` to an existing empty directory raises `FileExistsError` up front
  and says that a standalone record is written to a URI that does not exist
  yet.
- `PyPSA.to_datarecord` melts a time series whose component name holds a `"`
  or is `snapshot` or `period`, and accepts components whose names differ only
  by case, such as `Gen` and `gen`. `PyPSA.build` keeps the time series of a
  component named `snapshot`, or `period` in a multi-period network. No name
  is pasted into the `UNPIVOT` or `PIVOT` as an SQL identifier.
- `PyPSA.build` turns a per-connection input back into PyPSA's port columns.
  `efficiency` on a Link's bus2 connection is `efficiency2`, static or per
  snapshot.
- The PyPSA tool skips `Line.v_nom` and `ShuntImpedance.v_nom`, which PyPSA
  derives from the bus, and writes no `Bus.p`, `q`, `control`, `generator` or
  `sub_network`, so a solved network exports.
