from graphlib import CycleError

import pytest

from scripts.runtime_graph import inspect

POOLS = {"heavy_compute": {"slots": 1}}


def task(name, *deps):
    return dict(
        task_id=name,
        downstream_task_ids=list(deps),
        pool="heavy_compute",
        pool_slots=1,
        queue="spark",
        execution_timeout=60,
        is_mapped=False,
        retries=1,
    )


def test_topology():
    assert list(inspect([task("c"), task("a", "b"), task("b", "c")], POOLS)) == ["a", "b", "c"]
    with pytest.raises(CycleError):
        inspect([task("a", "b"), task("b", "a")], POOLS)


@pytest.mark.parametrize(
    "tasks",
    [
        [],
        [task("a", "b")],
        [task("a"), task("a")],
        [task("a") | dict(pool_slots=2)],
        [task("a") | dict(execution_timeout=None)],
    ],
)
def test_invalid_graph(tasks):
    with pytest.raises(ValueError):
        inspect(tasks, POOLS)
