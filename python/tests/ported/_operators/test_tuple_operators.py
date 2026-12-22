import math

import pytest
from typing import Tuple

from hgraph import (
    mul_,
    getitem_,
    and_,
    TS,
    graph,
    or_,
    min_,
    max_,
    contains_,
    sum_,
    mean,
    index_of,
    TIME_SERIES_TYPE_1,
    TIME_SERIES_TYPE_2,
    TSL,
    Size,
    add_,
    sub_,
    Series,
    collect,
    const,
    convert,
)
from hgraph.arrow import eval_, assert_, arrow
from hgraph.test import eval_node

def test_mul_tuples():
    assert eval_node(mul_, [(1, 2, 3)], [2]) == [(1, 2, 3, 1, 2, 3)]


def test_getitem_tuples():
    assert eval_node(getitem_, [(1, 2, 3)], [1]) == [2]


def test_getitem_fixed_tuple():
    @graph
    def g(a: TS[Tuple[int, int]], i: TS[int]) -> TS[int]:
        return a[i]

    assert eval_node(g, [(1, 2, 3)], [1]) == [2]


def test_getitem_heterogeneous_fixed_tuple_with_scalar_index():
    @graph
    def first(a: TS[Tuple[str, int]]) -> TS[str]:
        return a[0]

    @graph
    def last(a: TS[Tuple[str, int]]) -> TS[int]:
        return a[-1]

    values = [("one", 1), ("two", 2)]
    assert eval_node(first, values) == ["one", "two"]
    assert eval_node(last, values) == [1, 2]


def test_and_tuples():
    @graph
    def app(lhs: TS[Tuple[int, ...]], rhs: TS[Tuple[int, ...]]) -> TS[bool]:
        return and_(lhs, rhs)

    assert eval_node(app, [(1, 2), ()], [(3, 4), (3, 4)]) == [True, False]


def test_or_tuples():
    @graph
    def app(lhs: TS[Tuple[int, ...]], rhs: TS[Tuple[int, ...]]) -> TS[bool]:
        return or_(lhs, rhs)

    assert eval_node(app, [(1, 2), (), ()], [(3, 4), (3, 4), ()]) == [True, True, False]


@pytest.mark.parametrize("op", [and_, or_])
def test_logic_over_fixed_tuples(op):
    @graph
    def g(lhs: TS[tuple[int, str]], rhs: TS[tuple[int, str]]) -> TS[bool]:
        return op(lhs, rhs)

    assert eval_node(g, [(1, "a")], [(2, "b")]) == [True]


def test_min_tuple_unary():
    @graph
    def app(ts: TS[Tuple[int, ...]]) -> TS[int]:
        return min_(ts)

    assert eval_node(app, [(6, 3, 4, 5, 8)]) == [3]


def test_min_tuple_unary_default():
    @graph
    def app(ts: TS[Tuple[int, ...]]) -> TS[int]:
        return min_(ts, default_value=-1)

    assert eval_node(app, [()]) == [-1]


def test_min_tuple_binary():
    @graph
    def app(ts1: TS[Tuple[int, ...]], ts2: TS[Tuple[int, ...]]) -> TS[Tuple[int, ...]]:
        return min_(ts1, ts2)

    assert eval_node(app, [(10, 100)], [(999,)]) == [(10, 100)]


def test_min_tuple_multi():
    @graph
    def app(ts1: TS[Tuple[int, ...]], ts2: TS[Tuple[int, ...]], ts3: TS[Tuple[int, ...]]) -> TS[Tuple[int, ...]]:
        return min_(ts1, ts2, ts3)

    assert eval_node(app, [(10, 100)], [(999,)], [(1, 2, 3, 4)]) == [(1, 2, 3, 4)]


def test_max_tuple_unary():
    @graph
    def app(ts: TS[Tuple[int, ...]]) -> TS[int]:
        return max_(ts)

    assert eval_node(app, [(6, 3, 4, 5, 8)]) == [8]


def test_max_tuple_unary_default():
    @graph
    def app(ts: TS[Tuple[int, ...]]) -> TS[int]:
        return max_(ts, default_value=-1)

    assert eval_node(app, [()]) == [-1]


def test_sum_tuple_unary():
    @graph
    def app(ts: TS[Tuple[int, ...]]) -> TS[int]:
        return sum_(ts)

    assert eval_node(app, [(1, 2, 3), ()]) == [6, 0]


def test_mean_tuple_unary():
    @graph
    def app(ts: TS[Tuple[int, ...]]) -> TS[float]:
        return mean(ts)

    output = eval_node(app, [(1, 2, 3), ()])
    assert output[0] == 2.0
    assert math.isnan(output[1])


def test_contains_tuple():
    @graph
    def app(lhs: TS[Tuple[int, ...]], rhs: TS[int]) -> TS[bool]:
        return contains_(lhs, rhs)

    assert eval_node(app, [(1, 2, 3), None, ()], [4, 2, 3]) == [False, True, False]


def test_index_of():
    assert eval_node(
        index_of,
        [(1, 2, 3), None, (2, 3, 4), (-1, 0, 1)],
        [2, 1],
        resolution_dict={"ts": TS[tuple[int, ...]], "item": TS[int]},
    ) == [1, 0, -1, 2]


def test_add_tuple_scalar():

    eval_([(1, 2)], [3, 4], type_map=(TS[tuple[int, ...]], TS[int])) | add_ >> assert_((1, 2, 3), (1, 2, 4))


def test_add_tuple_tuple_non_strict():
    @graph
    def g(lhs: TS[Tuple[int, ...]], rhs: TS[Tuple[int, ...]]) -> TS[Tuple[int, ...]]:
        return add_(lhs, rhs, __strict__=False)

    assert eval_node(g, [(1, 2), None, (3,)], [None, (4,), None]) == [(1, 2), (1, 2, 4), (3, 4)]


def test_sub_tuple_scalar():

    eval_([(1, 2, 3, 4)], [3, 4], type_map=(TS[tuple[int, ...]], TS[int])) | sub_ >> assert_((1, 2, 4), (1, 2, 3))


def test_sub_tuple_scalar_cmp():
    @graph
    def g(lhs: TS[tuple[int, ...]], rhs: TS[int]) -> TS[tuple[int, ...]]:
        return sub_(lhs, rhs, cmp=lambda a, b: a == b)

    assert eval_node(g, [(1, 2, 3, 4)], [3, 4]) == [(1, 2, 4), (1, 2, 3)]


@pytest.mark.parametrize("elements", [(None, 1, 2), (1, None, 2), (1, 2, None)])
@pytest.mark.parametrize("source", ["convert", "series"])
def test_tuple_operators_keep_an_unset_element(source, elements):
    if source == "series":
        pa = pytest.importorskip("pyarrow")
        input_type, options = TS[Series[int]], {}
        value = pa.array(elements, type=pa.int64())
    else:
        input_type, options = TSL[TS[int], Size[3]], {"__strict__": False}
        value = {index: element for index, element in enumerate(elements) if element is not None}

    def run(op):
        @graph
        def g(ts: input_type) -> TS[tuple[int, ...]]:
            return op(convert[TS[tuple[int, ...]]](ts, **options))

        return eval_node(g, [value])

    assert run(lambda ts: ts + 9) == [(*elements, 9)]
    assert run(lambda ts: ts + const((9,), TS[tuple[int, ...]])) == [(*elements, 9)]
    assert run(lambda ts: ts * 2) == [elements * 2]
    assert run(lambda ts: ts - 1) == [tuple(element for element in elements if element != 1)]
    assert run(collect[TS[tuple[int, ...]]]) == [elements]
