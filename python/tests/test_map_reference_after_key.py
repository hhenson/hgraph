"""An input that reads no child of a ``map_`` result still hears from it (hgraph#2619)."""
import pytest

import hgraph as hg
from hgraph.test import eval_node

SETS = hg.TSD[int, hg.TSS[int]]
KEYS = [{7: {0}}]
SOURCE = [{0: {1}}, {0: {2}}, {0: {4}}, {0: {5}}]


def mapped(keys: SETS, source: SETS) -> SETS:
    # The branch publishes its reference after map_ has inserted the key.
    return hg.map_(lambda key, source: source[hg.const(0)], hg.pass_through(source), __keys__=hg.keys_(keys))


@pytest.mark.parametrize("skip", [
    lambda ts: hg.drop(ts, 1),
    lambda ts: hg.slice_(ts, 1, -1, 1),
], ids=["drop", "slice"])
def test_a_skipped_first_tick_does_not_lose_the_later_ones(skip):
    @hg.graph
    def run(keys: SETS, source: SETS) -> SETS:
        return skip(mapped(keys, source))

    assert eval_node(run, KEYS, SOURCE) == [None, {7: {1, 2}}, {7: {4}}, {7: {5}}]


def test_a_node_that_reads_nothing_is_woken_by_every_tick():
    woken = []

    @hg.sink_node
    def count(ts: SETS):
        woken.append(True)

    @hg.graph
    def run(keys: SETS, source: SETS):
        count(mapped(keys, source))

    eval_node(run, KEYS, SOURCE)
    assert len(woken) == 4


def test_a_later_key_is_heard_without_a_read():
    @hg.graph
    def run(keys: SETS, source: SETS) -> SETS:
        return hg.drop(mapped(keys, source), 2)

    assert eval_node(run, [{7: {0}}, {8: {0}}], SOURCE) == [None, None, {7: {1, 2, 4}, 8: {1, 2, 4}}, {7: {5}, 8: {5}}]
