"""A ``switch_`` branch that writes a dictionary of references (hgraph#2482)."""

import pytest

from hgraph import REF, REMOVE, TS, TSD, TSS, Removed, compute_node, graph, switch_
from hgraph.test import eval_node


def _tokens(d, depth):
    return d.value if depth == 0 else {k: _tokens(v, depth - 1) for k, v in d.items()}


def _run(plain, refs, depth, keys, d, e):
    @compute_node
    def first(d: refs) -> refs:
        return _tokens(d, depth)

    @compute_node
    def second(d: refs) -> refs:
        return _tokens(d, depth)

    @graph
    def use_first(d: plain, e: plain) -> plain:
        return first(d)

    @graph
    def use_second(d: plain, e: plain) -> plain:
        return second(e)

    seen = []

    @compute_node
    def copy(ts: plain) -> plain:
        seen.append(ts.delta_value)
        return ts.delta_value

    @compute_node
    def compare(ts: plain, copied: plain) -> TS[bool]:
        return ts.value == copied.value

    @graph
    def g(key: TS[bool], d: plain, e: plain) -> TS[bool]:
        out = switch_(key, {True: use_first, False: use_second}, d, e)
        return compare(out, copy(out))

    assert all(eval_node(g, keys, d, e))
    return seen


def test_a_dictionary_of_set_references_reports_its_change_against_the_old_branch():
    seen = _run(
        TSD[int, TSS[int]], TSD[int, REF[TSS[int]]], 1,
        [True, None, False], [{7: {1, 2}}, {7: {5}}], [{7: {2, 3}}],
    )
    assert seen == [{7: {1, 2}}, {7: {5}}, {7: {3, Removed(1), Removed(5)}}]


def test_a_source_that_ticks_with_the_branch_change_is_still_a_change_against_the_old_branch():
    seen = _run(
        TSD[int, TSS[int]], TSD[int, REF[TSS[int]]], 1,
        [True, False], [{7: {1, 2}}], [None, {7: {2, 3}}],
    )
    assert seen == [{7: {1, 2}}, {7: {3, Removed(1)}}]


@pytest.mark.parametrize(
    "leaf, d, e, change",
    [
        (TS[int], {7: {1: 1, 2: 2}}, {7: {2: 5, 3: 6}}, {7: {2: 5, 3: 6, 1: REMOVE}}),
        (
            TSS[int],
            {7: {1: {1}, 2: {2, 3}}},
            {7: {2: {3, 4}, 3: {6}}},
            {7: {2: {4, Removed(2)}, 3: {6}, 1: REMOVE}},
        ),
    ],
)
def test_a_dictionary_of_dictionaries_of_references(leaf, d, e, change):
    seen = _run(TSD[int, TSD[int, leaf]], TSD[int, TSD[int, REF[leaf]]], 2, [True, False], [d], [e])
    assert seen == [d, change]
