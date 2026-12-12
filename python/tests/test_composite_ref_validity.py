"""hgraph#2071: a composite reference is valid while some designated leaf is.

A non-peered ``REF`` designates a non-peered composite, which is valid exactly
while some child is valid (runtime spec ``time_series.md``, "Common state";
TS-9). A designation that stays set while every element is invalidated must
read invalid, through both ``valid`` and the token's ``is_valid``.
"""
from hgraph import REF, TS, TS_OUT, TSL, Size, compute_node, graph, valid
from hgraph.test import eval_node

_PAIR = TSL[TS[int], Size[2]]


@compute_node
def _publish_or_invalidate(step: TS[int], _output: TS_OUT[int] = None) -> TS[int]:
    if step.value > 0:
        return step.value
    _output.invalidate()


@compute_node(active=("clock",))
def _designation_valid(ts: REF[_PAIR], clock: TS[int]) -> TS[bool]:
    return ts.value.is_valid


@graph
def _valid_of_reference(ts: REF[_PAIR]) -> TS[bool]:
    return valid(ts)


def test_valid_of_a_composite_reference_follows_its_elements():
    @graph
    def app(step: TS[int]) -> TS[bool]:
        lhs = _publish_or_invalidate(step)
        rhs = _publish_or_invalidate(step)
        return _valid_of_reference(TSL.from_ts(lhs, rhs))

    assert eval_node(app, [1, 0, 2]) == [True, False, True]


def test_composite_reference_token_is_valid_follows_its_elements():
    @graph
    def app(step: TS[int]) -> TS[bool]:
        lhs = _publish_or_invalidate(step)
        rhs = _publish_or_invalidate(step)
        return _designation_valid(TSL.from_ts(lhs, rhs), step)

    assert eval_node(app, [1, 0, 2]) == [True, False, True]
