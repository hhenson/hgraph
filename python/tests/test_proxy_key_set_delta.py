"""The key set of a proxied dictionary reports keys, not published values."""

import hgraph as hg
from hgraph.test import eval_node


@hg.compute_node(valid=("key", "tick"))
def _late_reference(key: hg.TS[int], value: hg.REF[hg.TS[int]], tick: hg.TS[int]) -> hg.REF[hg.TS[int]]:
    # Key 2 publishes its reference at once; any other key waits for a value of 3.
    if key.value == 2 or tick.value >= 3:
        return value.value


@hg.graph
def _late(key: hg.TS[int], value: hg.TS[int]) -> hg.TS[int]:
    return _late_reference(key, value, value)


@hg.compute_node(valid=())
def _observe_set(keys: hg.TSS[int]) -> hg.TS[str]:
    delta = keys.delta_value
    return repr((sorted(keys.added()), sorted(keys.removed()), sorted(delta.added), sorted(delta.removed)))


@hg.compute_node(valid=())
def _observe_dict(value: hg.TSD[int, hg.TS[int]]) -> hg.TS[str]:
    if not value.key_set.modified:
        return None
    delta = value.key_set.delta_value
    return repr((sorted(delta.added), sorted(delta.removed)))


@hg.graph
def _observe_key_set(value: hg.TSD[int, hg.TS[int]]) -> hg.TS[str]:
    return _observe_set(value.key_set)


@hg.graph
def _set_of_proxy(value: hg.TSD[int, hg.TS[int]]) -> hg.TS[str]:
    # The nested graph reads the proxy; at this level key_set is the map_'s own.
    return hg.switch_(hg.const(True), {True: _observe_key_set}, hg.map_(_late, value))


@hg.graph
def _dict_of_proxy(value: hg.TSD[int, hg.TS[int]]) -> hg.TS[str]:
    return _observe_dict(hg.map_(_late, value))


@hg.graph
def _late_ref(key: hg.TS[int], value: hg.TS[int]) -> hg.REF[hg.TS[int]]:
    return _late_reference(key, value, value)


@hg.graph
def _late_dict(value: hg.TSD[int, hg.TS[int]]) -> hg.TSD[int, hg.REF[hg.TS[int]]]:
    return hg.map_(_late_ref, value)


@hg.graph
def _dict_of_proxy_over_link(value: hg.TSD[int, hg.TS[int]]) -> hg.TS[str]:
    # The switch_ output is a forwarding link, so the proxy's source is a link.
    return _observe_dict(hg.switch_(hg.const(True), {True: _late_dict}, value))


# Key 3 appears without a value, gets one, and is removed; key 4 is removed before it has one.
_CHANGES = [{2: 1}, {3: 2}, {3: 3}, {3: hg.REMOVE, 4: 1}, {4: hg.REMOVE}]


def test_key_set_input_reports_a_key_without_a_value():
    # hgraph#2359
    assert eval_node(_set_of_proxy, _CHANGES) == [
        repr(([2], [], [2], [])),
        repr(([3], [], [3], [])),
        None,
        repr(([4], [3], [4], [3])),
        repr(([], [4], [], [4])),
    ]


def test_dictionary_key_set_delta_reports_a_key_without_a_value():
    # hgraph#2359
    assert eval_node(_dict_of_proxy, _CHANGES[:4]) == [
        repr(([2], [])),
        repr(([3], [])),
        None,
        repr(([4], [3])),
    ]


def test_dictionary_key_set_delta_over_a_forwarding_link():
    # hgraph#2359
    assert eval_node(_dict_of_proxy_over_link, _CHANGES) == [
        repr(([2], [])),
        repr(([3], [])),
        None,
        repr(([4], [3])),
        repr(([], [4])),
    ]
