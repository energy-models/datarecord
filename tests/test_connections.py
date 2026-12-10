# SPDX-FileCopyrightText: datarecord contributors
#
# SPDX-License-Identifier: MIT

"""Connections as bus-keyed rows, and `bus` in the owner map's index.

Notes
-----
- [attributes over a multi-dim](https://energy-models.github.io/datarecord/reference/data-model/#a-multi-dimensions-column)
"""

from contextlib import nullcontext
from pathlib import Path
from typing import Any

import pytest

from datarecord.mutable import WorkingRecord
from datarecord.schema.schema import Schema
from datarecord.schema.specs import AttributeSpec
from datarecord.store.store import Revision
from tests.fixtures import (
    HandBuilt,
    broadcast,
    drop_connections,
    drop_entities,
    empty_child,
    empty_root,
    relation,
    schema,
    unpacked,
    write_attribute,
    write_axis,
    write_component,
    write_connections,
    write_multi_dim,
)

PROCESS = "Process"


def _connections(revision):
    """The resolved `connection` multi-dim, which these tests need a row of.

    No type: one `dimensions/connection.parquet` holds every type's rows, and these
    tests declare a single one.
    """
    return revision.record.dimensions["connection"]


def _root(store, declared: Schema | None = None) -> HandBuilt:
    """A layer with one Process with three connections, under `declared` else `schema()`."""
    layer = empty_root(store, declared or schema())
    write_axis(layer, "bus", [{"bus": b} for b in ("h2_north", "iron_ore", "dri")])
    write_component(layer, PROCESS, [{"entity": "steel_dri"}])
    write_connections(
        layer,
        [
            {"entity": "steel_dri", "bus": "h2_north"},
            {"entity": "steel_dri", "bus": "iron_ore"},
            {"entity": "steel_dri", "bus": "dri"},
        ],
    )
    write_attribute(
        layer,
        "efficiency",
        [
            {"ctype": PROCESS, "entity": "steel_dri", "bus": b, "value": v}
            for b, v in (("h2_north", 2.1), ("iron_ore", 1.6), ("dri", 1.0))
        ],
    )
    return layer


def _efficiencies(revision) -> dict[str, float]:
    resolved = broadcast(revision.record, "efficiency", "connection")
    return {bus: v for ((_, bus),), v in resolved.items()}


def test_connections_resolve_in_order(store):
    """A component's connections come back in the order of the file holding them."""
    revision = _root(store).commit()
    frame = unpacked(_connections(revision))
    assert list(frame["bus"]) == ["h2_north", "iron_ore", "dri"]


def test_patch_overrides_one_connection_only(store):
    """The sibling-clobbering case: `bus` in `owner_map_index` scopes ownership per connection."""
    root = _root(store).commit()
    root.materialise()

    child = empty_child(root)
    write_attribute(
        child,
        "efficiency",
        [
            {
                "ctype": PROCESS,
                "entity": "steel_dri",
                "bus": "h2_north",
                "value": 9.9,
            }
        ],
    )

    # The patched connection takes the child's value; its siblings keep the
    # root's rather than vanishing.
    assert _efficiencies(child.commit()) == {
        "h2_north": 9.9,
        "iron_ore": 1.6,
        "dri": 1.0,
    }


def test_patch_hits_the_bus_it_named_not_a_position(store):
    """An intermediate layer inserting a connection does not redirect a later patch."""
    root = _root(store).commit()
    root.materialise()

    # A middle layer prepends a connection, which under a positional encoding
    # would shift every later index by one.
    middle_layer = empty_child(root)
    write_connections(
        middle_layer,
        [{"entity": "steel_dri", "bus": "elec_north"}],
    )
    write_attribute(
        middle_layer,
        "efficiency",
        [
            {
                "ctype": PROCESS,
                "entity": "steel_dri",
                "bus": "elec_north",
                "value": 0.4,
            }
        ],
    )
    middle = middle_layer.commit()
    middle.materialise()

    leaf = empty_child(middle)
    write_attribute(
        leaf,
        "efficiency",
        [
            {
                "ctype": PROCESS,
                "entity": "steel_dri",
                "bus": "dri",
                "value": 7.7,
            }
        ],
    )

    assert _efficiencies(leaf.commit()) == {
        "h2_north": 2.1,
        "iron_ore": 1.6,
        "dri": 7.7,  # the bus the patch named
        "elec_north": 0.4,
    }


def test_component_level_attribute_is_unaffected(store):
    """A component attribute carries no `bus` column.

    `bus` is the `connection` multi-dim's field, so it is on the files of the
    attributes addressed by that multi-dim and on no others.

    Notes
    -----
    - [the long schema](https://energy-models.github.io/datarecord/reference/format/#attributesattrparquet)
    """
    layer = _root(store)
    write_attribute(
        layer,
        "p_nom",
        [{"ctype": PROCESS, "entity": "steel_dri", "value": 100.0}],
    )
    root = layer.commit()
    root.materialise()

    child = empty_child(root)
    write_attribute(
        child,
        "p_nom",
        [{"ctype": PROCESS, "entity": "steel_dri", "value": 250.0}],
    )

    df = relation(child.commit(), "p_nom").df()
    assert list(df["value"]) == [250.0]
    assert "bus" not in df.columns, (
        "`p_nom` is not addressed by the connection multi-dim"
    )


def test_restating_without_a_connection_removes_it(store):
    """A restatement omitting a connection drops its row and its `attributes/` rows."""
    root = _root(store).commit()
    root.materialise()

    child_layer = empty_child(root)
    drop_connections(child_layer, [("steel_dri", "iron_ore")])
    child = child_layer.commit()

    frame = unpacked(_connections(child))
    assert set(frame["bus"]) == {"h2_north", "dri"}
    # ... and the attribute rows go with it, which the map can scope per
    # connection only because `bus` is in `owner_map_index`.
    assert _efficiencies(child) == {"h2_north": 2.1, "dri": 1.0}


def test_a_dim_a_multi_dim_draws_on_still_broadcasts(store):
    """A NULL `bus` on a per-bus attribute is every bus, beside a `connection` multi-dim.

    The multi-dim carries its `bus` inside its own struct column, so the dim keeps
    its axis to expand against.

    Notes
    -----
    - [the broadcast rule](https://energy-models.github.io/datarecord/reference/data-model/#the-broadcast-rule)
    - [multi-dims](https://energy-models.github.io/datarecord/reference/data-model/#multi-dimensions)
    """
    price = AttributeSpec(dtype="float", dims={"bus", "snapshot"})
    declared = schema(attributes={"Bus": {"marginal_price": price}}, partial={"bus"})
    layer = empty_root(store, declared)
    write_axis(layer, "bus", [{"bus": "north"}, {"bus": "south"}])
    write_attribute(layer, "marginal_price", [{"value": 5.0}], connection=False)
    root = layer.commit()
    root.materialise()

    child_layer = empty_child(root)
    write_attribute(
        child_layer,
        "marginal_price",
        [{"bus": "south", "value": 7.0}],
        connection=False,
    )
    child = child_layer.commit()

    def prices(revision):
        resolved = broadcast(revision.record, "marginal_price", "bus")
        return {bus: v for (bus,), v in resolved.items()}

    assert prices(root) == {"north": 5.0, "south": 5.0}, "one row, every bus"
    assert prices(child) == {"north": 5.0, "south": 7.0}, "a patch hits its bus"
    assert "bus" in root.record.flags()["marginal_price"].broadcast


def test_a_null_connection_broadcasts_to_every_connection(store):
    """A NULL struct is every tuple of the multi-dim, as a NULL dim is every label.

    Notes
    -----
    - [the broadcast rule](https://energy-models.github.io/datarecord/reference/data-model/#the-broadcast-rule)
    """
    root = _root(store).commit()
    child = empty_child(root)
    target = Path(child.dir, "attributes")
    target.mkdir(parents=True, exist_ok=True)
    store.workspace.con.sql(
        """
        SELECT NULL::STRUCT(entity VARCHAR, bus VARCHAR) AS connection,
               'efficiency' AS attribute, NULL::DOUBLE AS breakpoint, 0.5 AS value
        """
    ).to_parquet(str(target / "efficiency.parquet"))
    assert _efficiencies(child.commit()) == {
        "h2_north": 0.5,
        "iron_ore": 0.5,
        "dri": 0.5,
    }


def test_a_layer_owns_every_tuple_of_a_multi_dim_outside_partial(store):
    """Not `partial`, a layer touching one connection owns them all.

    A removed tuple's values still go, though no map row names it.

    Notes
    -----
    - [partial](https://energy-models.github.io/datarecord/reference/layers/#partial)
    """
    root = _root(store, schema(partial={"scenario"})).commit()
    child = empty_child(root)
    write_attribute(
        child,
        "efficiency",
        [{"entity": "steel_dri", "bus": "h2_north", "value": 9.9}],
    )
    assert _efficiencies(child.commit()) == {"h2_north": 9.9}, (
        "the child restates the attribute"
    )

    gone = empty_child(root)
    drop_connections(gone, [("steel_dri", "iron_ore")])
    assert _efficiencies(gone.commit()) == {"h2_north": 2.1, "dri": 1.0}


def _connection(entity, bus):
    """One `connection` tuple, as `add` takes it."""
    return [{"entity": entity, "bus": bus}]


def test_add_refuses_a_tuple_naming_a_removed_entity(store):
    """Below a materialised node too: its resolved axis lacks the label.

    Notes
    -----
    - [deletion](https://energy-models.github.io/datarecord/reference/layers/#removing-labels)
    """
    root = _root(store).commit()
    staged = WorkingRecord(root.record)
    staged.remove("entity", ["steel_dri"])
    removed = root.store.commit(staged)
    removed.materialise()

    revived = WorkingRecord(removed.record)
    with pytest.raises(
        KeyError, match=r"names 'entity' labels \['steel_dri'\] in 'connection.entity'"
    ):
        revived.add("connection", _connection("steel_dri", "dri"))


def _add_furnace(staged):
    staged.add("entity", ["blast_furnace"], ctype=PROCESS)


def _connect_furnace(staged):
    _add_furnace(staged)
    staged.add("connection", _connection("blast_furnace", "dri"))


def _disconnect_steel(staged):
    pairs = [{"entity": "steel_dri", "bus": b} for b in ("h2_north", "iron_ore", "dri")]
    staged.remove("connection", pairs)


_DANGLING = r"dimensions/connection.parquet names 'entity' labels \['steel_dri'\]"


@pytest.mark.parametrize(
    ("edit", "outcome"),
    [
        pytest.param(_add_furnace, nullcontext(), id="other-subject"),
        pytest.param(
            _connect_furnace, pytest.raises(ValueError, match=_DANGLING), id="restated"
        ),
        pytest.param(_disconnect_steel, nullcontext(), id="repaired"),
    ],
)
def test_a_tuple_an_ancestor_left_dangling_fails_the_next_restatement(
    store, edit, outcome
):
    """A layer restating a multi-dim is checked whole, so it drops or repairs what an ancestor left.

    Notes
    -----
    - [deletion](https://energy-models.github.io/datarecord/reference/layers/#removing-labels)
    """
    root = _root(store).commit()
    dangling_layer = empty_child(root)
    drop_entities(dangling_layer, ["steel_dri"])
    dangling = dangling_layer.commit()

    staged = WorkingRecord(dangling.record)
    edit(staged)
    with outcome:
        dangling.store.commit(staged)


def test_set_requires_every_party_to_exist(store):
    """The buyer need not carry `price`, but it must be an entity.

    Notes
    -----
    - [validation](https://energy-models.github.io/datarecord/reference/editing/#validation)
    """
    staged = WorkingRecord(_contract_root(store).record)
    contract: dict[str, Any] = {"from": "plant", "to": "nobody"}
    with pytest.raises(KeyError, match="nobody"):
        staged.set("price", 3.0, **contract)


def test_a_removed_tuple_outside_partial_stays_removed_past_a_materialised_node(
    store,
):
    """Its values are owned per attribute, so only the resolved dead tuples drop them.

    Notes
    -----
    - [materialised revisions](https://energy-models.github.io/datarecord/reference/resolution/#materialised-revisions)
    """
    root = _root(store, schema(partial={"scenario"})).commit()
    dead = Path(store.resolved_dir(root.id), "dead")
    root.materialise()
    assert not dead.exists() or not any(dead.iterdir()), "nothing dead, no file"

    staged = WorkingRecord(root.record)
    staged.remove("entity", ["steel_dri"])
    removed = root.store.commit(staged)
    removed.materialise()
    assert Path(store.resolved_dir(removed.id), "dead", "connection.parquet").exists()

    assert _efficiencies(empty_child(removed).commit()) == {}


@pytest.mark.parametrize(
    ("dim", "label", "typed", "revived"),
    [
        pytest.param(
            "bus",
            "dri",
            {},
            {"h2_north": 2.1, "iron_ore": 1.6, "dri": 1.0},
            id="bus outside partial",
        ),
        pytest.param(
            "entity", "steel_dri", {"ctype": PROCESS}, {}, id="entity in partial"
        ),
    ],
)
def test_a_readded_label_revives_its_values_only_outside_the_owner_index(
    store, dim, label, typed, revived
):
    """Owned per entity through `connection.entity`: a removed bus revives, a removed entity does not.

    Notes
    -----
    - [deletion](https://energy-models.github.io/datarecord/reference/layers/#removing-labels)
    - [a field of a multi-dimension](https://energy-models.github.io/datarecord/reference/layers/#a-field-of-a-multi-dimension)
    """
    root = _root(store, schema(partial={"scenario"})).commit()
    staged = WorkingRecord(root.record)
    staged.remove(dim, [label])
    removed = root.store.commit(staged)
    removed.materialise()

    readded = WorkingRecord(removed.record)
    readded.add(dim, [label], **typed)
    readded.add("connection", _connection("steel_dri", "dri"))
    assert _efficiencies(removed.store.commit(readded)) == revived, (
        "the root's rows revive along a dimension outside the owner map's index only"
    )


# -- a multi-dim drawing twice on `entity` ----------------------------------

SELLER, BUYER = "Generator", "Load"


def _contract_root(store) -> Revision:
    """Two contracts `(from, to)`, from one seller to two buyers.

    `price` is over `{contract, snapshot}`, so no top-level `entity` names
    either party: both ride inside the `contract` struct.
    """
    price = AttributeSpec(dtype="float", dims={"contract", "snapshot"})
    declared = schema(
        attributes={SELLER: {"price": price}},
        partial={"scenario", "contract"},
        multi_dims={
            "connection": {"entity": "entity", "bus": "bus"},
            "contract": {"from": "entity", "to": "entity"},
        },
    )
    layer = empty_root(store, declared)
    write_component(layer, SELLER, [{"entity": "plant"}])
    write_component(layer, BUYER, [{"entity": "mill"}, {"entity": "smelter"}])
    write_multi_dim(
        layer,
        "contract",
        [
            {"contract": {"from": "plant", "to": "mill"}},
            {"contract": {"from": "plant", "to": "smelter"}},
        ],
    )
    Path(layer.dir, "attributes").mkdir(parents=True, exist_ok=True)
    store.workspace.con.sql(
        """
        SELECT {'from': 'plant', 'to': c}::STRUCT("from" VARCHAR, "to" VARCHAR)
                   AS contract,
               NULL::TIMESTAMP AS snapshot, 'price' AS attribute, v AS value
        FROM (VALUES ('mill', 10.0), ('smelter', 20.0)) t(c, v)
        """
    ).to_parquet(str(Path(layer.dir, "attributes", "price.parquet")))
    return layer.commit()


def _prices(record) -> dict[str, float]:
    df = record.attributes["price"].df()
    return {c["to"]: v for c, v in zip(df["contract"], df["value"], strict=True)}


def test_remove_reaches_a_multi_dims_second_entity_before_and_after_commit(store):
    """Removing the buyer removes its contract, as removing the seller would.

    Staging drops the parent's and its own rows for the `to` entity, as the fold.

    Notes
    -----
    - [add / remove](https://energy-models.github.io/datarecord/reference/editing/#add-and-remove)
    - [deletion](https://energy-models.github.io/datarecord/reference/layers/#removing-labels)
    """
    root = _contract_root(store)
    assert _prices(root.record) == {"mill": 10.0, "smelter": 20.0}
    staged = WorkingRecord(root.record)
    contract: dict[str, Any] = {"from": "plant", "to": "mill"}
    staged.set("price", 30.0, **contract)
    assert _prices(staged)["mill"] == 30.0, "the staged value reads before removal"
    staged.remove("entity", ["mill"])
    assert _prices(staged) == {"smelter": 20.0}, "neither the base's nor the staged"

    child = root.store.commit(staged)
    assert _prices(child.record) == {"smelter": 20.0}, "the `to` entity's row is gone"
    contracts = child.record.dimensions["contract"]
    assert len(contracts) == 1, "its tuple went with it"


def test_set_addresses_a_multi_dims_fields_by_keyword(store):
    """Each party is its own keyword, one label or a list; `entity=` is neither.

    Notes
    -----
    - [set](https://energy-models.github.io/datarecord/reference/editing/#set)
    """
    staged = WorkingRecord(_contract_root(store).record)
    contract: dict[str, Any] = {"from": "plant", "to": "mill"}
    staged.set("price", 30.0, **contract)
    assert len(staged.attributes["price"]) == 2, "one row per contract"
    assert _prices(staged) == {"mill": 30.0, "smelter": 20.0}

    plant: dict[str, Any] = {"from": "plant"}
    staged.set("price", 40.0, to=["smelter"], **plant)
    assert _prices(staged) == {"mill": 30.0, "smelter": 40.0}, "a list fills `to`"

    with pytest.raises(ValueError, match=r"\['snapshot', 'from', 'to'\]"):
        staged.set("price", {"mill": 50.0})
    with pytest.raises(ValueError, match=r"\['to'\] was not given"):
        staged.set("price", 50.0, **plant)
    with pytest.raises(ValueError, match=r"does not vary over \['entity'\]"):
        staged.set("price", 50.0, entity=["mill"])
