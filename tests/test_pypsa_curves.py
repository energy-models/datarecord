# SPDX-FileCopyrightText: datarecord contributors
#
# SPDX-License-Identifier: MIT

"""PyPSA's piecewise curves round-trip as attributes with points (#176)."""

from __future__ import annotations

import pandas as pd
import pypsa
import pytest

from datarecord.tools.pypsa import PyPSA
from tests.fixtures import export_network


def _network() -> pypsa.Network:
    """Two generators with curves of different length, a scalar-cost one, and a storage unit with a curve over `p_dispatch_pu`."""
    n = pypsa.Network(snapshots=pd.date_range("2030", periods=3, freq="h"))
    n.add("Bus", "b")
    n.add("Load", "l", bus="b", p_set=[50.0, 250.0, 420.0])
    n.add(
        "Generator",
        "gas",
        bus="b",
        p_nom=300,
        marginal_cost={0.0: 0.0, 0.5: 35.0, 1.0: 100.0},
    )
    n.add("Generator", "coal", bus="b", p_nom=200, marginal_cost={0.0: 0.0, 1.0: 40.0})
    n.add("Generator", "peak", bus="b", p_nom=500, marginal_cost=300.0)
    n.add(
        "StorageUnit",
        "battery",
        bus="b",
        p_nom=50,
        max_hours=2,
        marginal_cost={0.0: 0.0, 1.0: 5.0},
    )
    return n


@pytest.fixture
def networks(store):
    n = _network()
    return n, PyPSA.build(export_network(n, store).record)


@pytest.mark.parametrize(
    ("component", "attribute"),
    [
        pytest.param("generators", "marginal_cost", id="ragged-generator-curves"),
        pytest.param(
            "storage_units", "marginal_cost", id="storage-unit-over-p_dispatch_pu"
        ),
    ],
)
def test_a_curve_comes_back_as_written(networks, component, attribute):
    n, m = networks
    pd.testing.assert_frame_equal(
        m.c[component].piecewise[attribute],
        n.c[component].piecewise[attribute],
        check_dtype=False,
        check_like=True,
    )


def test_the_scalar_beside_the_curves_comes_back(networks):
    n, m = networks
    pd.testing.assert_series_equal(
        m.c.generators.static["marginal_cost"].sort_index(),
        n.c.generators.static["marginal_cost"].sort_index(),
        check_dtype=False,
    )


def test_the_rebuilt_network_solves_to_the_same_objective(networks):
    """The objective is the check #176 failed: a dropped curve prices the dispatch at zero."""
    n, m = networks
    n.optimize(solver_name="highs")
    m.optimize(solver_name="highs")
    assert m.objective == pytest.approx(n.objective, rel=1e-9), (
        "the rebuilt network prices dispatch along the same curves"
    )
    assert n.objective > 0, "the curves price some dispatch"
