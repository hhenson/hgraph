"""``passive(ts)`` is part of a node's identity (hgraph#2339)."""

import pytest

from hgraph import TS, TSL, Size, graph, passive
from hgraph.test import eval_node

PAIR = TSL[TS[int], Size[2]]


@pytest.mark.parametrize("passive_first", [True, False])
@pytest.mark.parametrize("sign", [1, -1])
def test_passive_and_active_uses_of_one_operator_stay_separate(passive_first, sign):
    def op(a, b):
        return a + b if sign == 1 else a - b

    @graph
    def g(a: TS[int], b: TS[int]) -> PAIR:
        if passive_first:
            gated = op(a, passive(b))
            total = op(a, b)
        else:
            total = op(a, b)
            gated = op(a, passive(b))
        return TSL.from_ts(gated, total)

    assert eval_node(g, [1, None, 2], [10, 20, None]) == [
        {0: 1 + sign * 10, 1: 1 + sign * 10},
        {1: 1 + sign * 20},
        {0: 2 + sign * 20, 1: 2 + sign * 20},
    ]


def test_passive_on_different_inputs_stays_separate():
    @graph
    def g(a: TS[int], b: TS[int]) -> PAIR:
        return TSL.from_ts(passive(a) + b, a + passive(b))

    assert eval_node(g, [1, None, 2], [10, 20, None]) == [{0: 11, 1: 11}, {0: 21}, {1: 22}]
