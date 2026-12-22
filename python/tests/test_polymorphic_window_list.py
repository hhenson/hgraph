"""A window and a growing list over a struct hold its subclasses (hgraph#2323)."""

from dataclasses import dataclass

import pytest

from hgraph import (
    MIN_TD,
    TS,
    TSB,
    TSD,
    TSL,
    TSW,
    CompoundScalar,
    Size,
    TimeSeriesSchema,
    WindowSize,
    compute_node,
    const,
    feedback,
    graph,
    map_,
    to_window,
)
from hgraph.test import eval_node


def _types():
    # Fresh classes for each test: the types a graph knows are fixed when it is wired.
    @dataclass(frozen=True)
    class Base(CompoundScalar):
        id: int

    @dataclass(frozen=True)
    class A(Base):
        extra: str = "a"

    return Base, A


@pytest.mark.parametrize("period", [2, MIN_TD * 2], ids=["count", "duration"])
def test_to_window_keeps_a_subclass(period):
    Base, A = _types()

    @compute_node
    def read(ts: TSW[Base]) -> TS[tuple[Base, ...]]:
        return tuple(ts.value)

    @graph
    def g(ts: TS[Base]) -> TS[tuple[Base, ...]]:
        return read(to_window(ts, period, period))

    # A duration window can also keep the first sample, and ticks again as its samples expire.
    ticks = eval_node(g, [Base(id=1), A(id=2), A(id=3)])
    assert ticks[:2] == [(Base(id=1),), (Base(id=1), A(id=2))]
    assert ticks[2][-2:] == (A(id=2), A(id=3))


def test_to_window_inside_map_keeps_a_subclass():
    Base, A = _types()

    @compute_node
    def last(ts: TSW[Base]) -> TS[Base]:
        return tuple(ts.value)[-1]

    @graph
    def one(ts: TS[Base]) -> TS[Base]:
        return last(to_window(ts, 2, 1))

    @graph
    def g(ts: TSD[str, TS[Base]]) -> TSD[str, TS[Base]]:
        return map_(one, ts)

    assert eval_node(g, [{"k": Base(id=1)}, {"k": A(id=2)}]) == [{"k": Base(id=1)}, {"k": A(id=2)}]


def test_python_node_writes_a_subclass_to_a_window():
    Base, A = _types()
    Window = TSW[Base, WindowSize[2], WindowSize[1]]

    class Holder(TimeSeriesSchema):
        w: Window

    @compute_node
    def produce(ts: TS[Base]) -> Window:
        return ts.value

    @compute_node
    def produce_field(ts: TS[Base]) -> TSB[Holder]:
        return {"w": ts.value}

    @compute_node
    def read(ts: Window) -> TS[tuple[Base, ...]]:
        return tuple(ts.value)

    @graph
    def alone(ts: TS[Base]) -> TS[tuple[Base, ...]]:
        return read(produce(ts))

    @graph
    def in_bundle(ts: TS[Base]) -> TS[tuple[Base, ...]]:
        return read(produce_field(ts).w)

    for g in (alone, in_bundle):
        assert eval_node(g, [Base(id=1), A(id=2)]) == [(Base(id=1),), (Base(id=1), A(id=2))]


def test_growing_list_keeps_a_subclass():
    Base, A = _types()
    Growing = TSL[TS[Base], Size[-1]]

    @compute_node
    def produce(ts: TS[Base]) -> Growing:
        return {0: ts.value}

    @compute_node
    def read(ts: Growing) -> TS[Base]:
        return ts[0].value

    @graph
    def through_feedback(ts: TS[Base]) -> TS[Base]:
        held = feedback(Growing)
        held(produce(ts))
        return read(held())

    @graph
    def constant() -> TS[Base]:
        return read(const({0: A(id=5)}, Growing))

    assert eval_node(produce, [Base(id=1), A(id=2)]) == [{0: Base(id=1)}, {0: A(id=2)}]
    assert eval_node(through_feedback, [Base(id=1), A(id=2)]) == [None, Base(id=1), A(id=2)]
    assert eval_node(constant) == [A(id=5)]


def test_a_later_graph_holds_a_new_subclass():
    Base, A = _types()
    Growing = TSL[TS[Base], Size[-1]]

    @compute_node
    def produce(ts: TS[Base]) -> Growing:
        return {0: ts.value}

    @compute_node
    def last(ts: TSW[Base]) -> TS[Base]:
        return tuple(ts.value)[-1]

    @graph
    def window(ts: TS[Base]) -> TS[Base]:
        return last(to_window(ts, 2, 1))

    assert eval_node(produce, [A(id=1)]) == [{0: A(id=1)}]
    assert eval_node(window, [A(id=1)]) == [A(id=1)]

    @dataclass(frozen=True)
    class B(Base):
        other: str = "b"

    assert eval_node(produce, [B(id=1)]) == [{0: B(id=1)}]
    assert eval_node(window, [B(id=1)]) == [B(id=1)]
