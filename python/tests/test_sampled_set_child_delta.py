"""A set child of a sampled collection delta is a SetDelta (hgraph#2152).

A sampled collection gives Python its current value in the form a delta has
(RFC 0050). Each set child must arrive as ``SetDelta(added=<members>,
removed=frozenset())``, as the C++ capture builds it, not as a plain set of
the members: a node reading ``.added`` / ``.removed`` must not fail on the
cycle a ``switch_`` branch starts.
"""

import _hgraph

import hgraph as hg
from hgraph._wiring._core import _unwrap
from hgraph._wiring._graph import _as_wired
from hgraph._wiring._sentinels import _SetDelta
from hgraph.test import eval_node


def _switch(selector, branches, output, *inputs):
    cases = _hgraph.switch_cases(
        {key: _as_wired(branch) for key, branch in branches.items()},
        key_type=_unwrap(selector).ts_type,
    )
    return hg.wire("switch_", selector, cases, *inputs, __output_type__=output)


class _SetHolder(hg.TimeSeriesSchema):
    items: hg.TSS[int]
    count: hg.TS[int]


_SetDict = hg.TSD[str, hg.TSS[int]]
_SetBundle = hg.TSB[_SetHolder]
_SetList = hg.TSL[hg.TSS[int], hg.Size[2]]


def _sampled_child_deltas(schema, value, path):
    """Start a switch branch over ``value`` one cycle after it ticks and record
    the set child at ``path`` of the delta on each cycle the branch delivers."""
    observations = []

    @hg.graph
    def pass_through(source: schema) -> schema:
        return source

    @hg.sink_node(valid=())
    def observe(source: schema):
        child = source.delta_value
        for step in path:
            child = child[step]
        observations.append((isinstance(child, _SetDelta), set(child.added), set(child.removed)))

    @hg.graph
    def run(choice: hg.TS[int], source: schema):
        observe(_switch(choice, {0: pass_through}, schema, source))

    # The source ticks at the first cycle; the branch starts (and samples
    # it) at the second, when the source does not tick.
    eval_node(run, [None, 0], [value])
    return observations


def test_sampled_dictionary_set_child_is_a_set_delta():
    assert _sampled_child_deltas(_SetDict, {"a": {1, 2}}, ["a"]) == [(True, {1, 2}, set())]


def test_sampled_bundle_set_field_is_a_set_delta():
    assert _sampled_child_deltas(_SetBundle, {"items": {1, 2}, "count": 2}, ["items"]) == [
        (True, {1, 2}, set())
    ]


def test_sampled_list_set_element_is_a_set_delta():
    assert _sampled_child_deltas(_SetList, {0: {1, 2}, 1: {3}}, [0]) == [(True, {1, 2}, set())]
