"""hgraph#2578: a ``REF`` input given a ``TSL`` or ``TSB`` made of separate
ports holds its reference from the start, as one given a single output does.
The parts of the reference have no value until they tick."""

import pytest

from hgraph import REF, TS, TSB, TSL, Size, TimeSeriesSchema, combine, compute_node, graph, map_, switch_, TSD
from hgraph.test import eval_node


class Pair(TimeSeriesSchema):
    a: TS[int]
    b: TS[int]


LIST = TSL[TS[int], Size[2]]
BUNDLE = TSB[Pair]


def made(tp, a, b):
    return TSL.from_ts(a, b) if tp is LIST else combine[BUNDLE](a=a, b=b)


def single(tp):
    @compute_node(valid=())
    def one_output(a: TS[int], b: TS[int]) -> tp:
        values = {k: v.value for k, v in (("a", a), ("b", b)) if v.modified}
        return {"ab".index(k): v for k, v in values.items()} if tp is LIST else values

    return one_output


def passive(tp):
    @compute_node(active=("clock",), valid=("clock",))
    def read(clock: TS[int], ts: REF[tp]) -> TS[str]:
        return f"{ts.valid} {ts.valid and ts.value.is_valid}"

    return read


def active(tp):
    @compute_node(valid=())
    def read(ts: REF[tp]) -> TS[str]:
        return f"{ts.valid} {ts.modified}"

    return read


@pytest.mark.parametrize("tp", [LIST, BUNDLE], ids=["list", "bundle"])
@pytest.mark.parametrize("separate", [True, False], ids=["separate ports", "one output"])
def test_a_passive_reader_has_the_reference_in_the_first_cycle(tp, separate):
    @graph
    def g(clock: TS[int], a: TS[int], b: TS[int]) -> TS[str]:
        return passive(tp)(clock, made(tp, a, b) if separate else single(tp)(a, b))

    assert eval_node(g, [1, 2, 3], [None, 5, None], [None, None, None]) == ["True False", "True True", "True True"]


@pytest.mark.parametrize("tp", [LIST, BUNDLE], ids=["list", "bundle"])
def test_an_active_reader_runs_once_at_the_start(tp):
    @graph
    def g(a: TS[int], b: TS[int]) -> TS[str]:
        return active(tp)(made(tp, a, b))

    assert eval_node(g, [None, 5, 6, None], [None, None, None, 7]) == ["True True", None, None, None]


@pytest.mark.parametrize("tp", [LIST, BUNDLE], ids=["list", "bundle"])
def test_a_value_reader_waits_for_a_part(tp):
    @compute_node
    def value(ts: tp) -> TS[int]:
        return sum(1 for v in ts.values() if v.valid)

    @compute_node
    def forward(ts: REF[tp]) -> REF[tp]:
        return ts.value

    @graph
    def g(a: TS[int], b: TS[int]) -> TS[int]:
        return value(forward(made(tp, a, b)))

    assert eval_node(g, [None, 5, None, None], [None, None, None, 7]) == [None, 1, None, 2]


@pytest.mark.parametrize("tp", [LIST, BUNDLE], ids=["list", "bundle"])
def test_a_branch_has_the_reference_when_it_starts(tp):
    @graph
    def branch(clock: TS[int], a: TS[int], b: TS[int]) -> TS[str]:
        return passive(tp)(clock, made(tp, a, b))

    @graph
    def g(key: TS[int], clock: TS[int], a: TS[int], b: TS[int]) -> TS[str]:
        return switch_(key, {1: branch, 2: branch}, clock, a, b)

    assert eval_node(g, [1, None, 2, None], [1, 2, 3, 4], [None, None, None, 5], [None]) == [
        "True False", "True False", "True False", "True True",
    ]


@pytest.mark.parametrize("tp", [LIST, BUNDLE], ids=["list", "bundle"])
def test_a_mapped_graph_has_the_reference_when_its_key_arrives(tp):
    @graph
    def child(clock: TS[int], a: TS[int], b: TS[int]) -> TS[str]:
        return passive(tp)(clock, made(tp, a, b))

    @graph
    def g(clock: TSD[str, TS[int]], a: TS[int], b: TS[int]) -> TSD[str, TS[str]]:
        return map_(child, clock, a, b)

    actual = eval_node(g, [{"x": 1}, {"y": 1}, {"x": 2}], [None, None, 5], [None])
    assert actual == [{"x": "True False"}, {"y": "True False"}, {"x": "True True"}]
