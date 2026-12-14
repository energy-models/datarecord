# SPDX-FileCopyrightText: datarecord contributors
#
# SPDX-License-Identifier: MIT

"""`select` at half of 17520 snapshots, read off an attribute of about 17.5 million rows.

The kept labels are joined to the attribute's rows, and DuckDB has to know
there are thousands of them to build its hash join on them rather than on the
attribute. A `snapshot` tuple over `timestep`, as the PyPSA tool writes it,
has to push the kept labels into the scan as a flat `snapshot` does.

Notes
-----
- [selecting](https://energy-models.github.io/datarecord/reference/selecting/)
"""

from datetime import datetime, timedelta
from time import perf_counter

import pytest

from datarecord import AttributeSpec, WorkingRecord
from tests.fixtures import empty_root, schema

ENTITIES = 1000
SNAPSHOTS = [datetime(2013, 1, 1) + timedelta(hours=h) for h in range(2 * 8760)]


@pytest.fixture(scope="module", params=["flat", "tuple"])
def record(module_store, request):
    """`p` over every connection, one per entity, and every snapshot, a flat label or a tuple over `timestep`."""
    tupled = request.param == "tuple"
    over = {"p": AttributeSpec(dtype="float", dims={"connection", "snapshot"})}
    declared = (
        schema(
            dims={"timestep": "datetime"},
            multi_dims={
                "connection": {"entity": "entity", "bus": "bus"},
                "snapshot": {"timestep": "timestep"},
            },
            attributes={"Link": over},
        )
        if tupled
        else schema(dims={"snapshot": "datetime"}, attributes={"Link": over})
    )
    root = empty_root(module_store, declared).commit()
    connection = "{'entity': 'e' || i, 'bus': 'b' || (i % 100)} AS connection"
    at = "TIMESTAMP '2013-01-01' + to_hours(h)"
    snapshot = f"{{'timestep': {at}}}" if tupled else at
    with WorkingRecord(root.record) as w:
        w.add("bus", [f"b{i}" for i in range(100)])
        w.add("entity", [f"e{i}" for i in range(ENTITIES)], ctype="Link")
        w.add(
            "connection", w.con.sql(f"SELECT {connection} FROM range({ENTITIES}) r(i)")
        )
        if tupled:
            w.add("timestep", SNAPSHOTS)
            w.add(
                "snapshot",
                w.con.sql(
                    f"SELECT {snapshot} AS snapshot FROM range({len(SNAPSHOTS)}) s(h)"
                ),
            )
        else:
            w.add("snapshot", SNAPSHOTS)
        w.set(
            "p",
            w.con.sql(
                f"SELECT {connection}, {snapshot} AS snapshot,"
                f" (i * h % 7)::DOUBLE AS value"
                f" FROM range({ENTITIES}) e(i), range({len(SNAPSHOTS)}) s(h)"
            ),
        )
        return (
            module_store.commit(w).record,
            "timestep" if tupled else "snapshot",
            0.25 if tupled else 0.15,
        )


@pytest.mark.benchmark
def test_selecting_half_the_snapshots_is_quick(record):
    record, keyword, limit = record
    kept = SNAPSHOTS[::2]
    timings = []
    for _ in range(3):
        start = perf_counter()
        ((rows,),) = (
            record.select(**{keyword: kept})
            .attributes["p"]
            .aggregate("count(*)")
            .fetchall()
        )
        timings.append(perf_counter() - start)

    print(f"\nselect and count {rows} rows: {', '.join(f'{t:.3f}s' for t in timings)}")
    assert rows == ENTITIES * len(kept), (
        "the selection keeps every connection at each kept snapshot"
    )
    assert min(timings) <= limit, (
        f"selecting {len(kept)} of {len(SNAPSHOTS)} snapshots of {ENTITIES * len(SNAPSHOTS)}"
        f" attribute rows builds its hash join on the kept labels, and so counts them"
        f" in at most {limit * 1000:.0f} ms, took {min(timings):.3f}s"
    )
