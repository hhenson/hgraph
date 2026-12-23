"""Images that a released hgraph wrote still load (hgraph#2608).

An image loads only where every node signs what it signed when the image was
taken, so each case compares the signatures of its nodes with the release's.
``released_checkpoints_0_9_41.json`` holds one day of each case, written by the
published 0.9.41. NEVER write it again from the current code. To add a case,
install hgraph and hgraph-persistence 0.9.41 and run this file with a path: it
writes the images of all cases there.
"""
import base64
import json
import sys
from datetime import timedelta
from pathlib import Path

import hgraph as hg
import hgraph_persistence as persistence
import pytest
from hgraph.nodes import keys_where_true, pass_through_node, where_true

IMAGES = Path(__file__).with_name("released_checkpoints_0_9_41.json")


# A bundle and a Python callback sign their module. Pinned, because this file
# has another name under pytest than as a script.
MODULE = "released_checkpoints"


class Pair(hg.TimeSeriesSchema):
    __module__ = MODULE

    a: hg.TS[int]
    b: hg.TS[int]


SET, DICT, FLAGS = hg.TSS[int], hg.TSD[int, hg.TS[int]], hg.TSD[int, hg.TS[bool]]
LIST, PAIR = hg.TSL[hg.TS[int], hg.Size[2]], hg.TSB[Pair]
SETS, PAIRS = hg.TSD[int, SET], hg.TSD[int, PAIR]

# The two days of each shape: the second one changes what the first one left.
DAYS = {
    SET: ([{1, 2}, {3}], [{4, hg.Removed(1)}, {5}]),
    DICT: ([{1: 1, 2: 2}, {3: 3}], [{1: hg.REMOVE, 4: 4}, {5: 5}]),
    FLAGS: ([{1: True, 2: False}, {3: True}], [{1: hg.REMOVE, 2: True}, {3: False}]),
    LIST: ([{0: 1}, {1: 2}], [{0: 3}, {1: 4}]),
    PAIR: ([{"a": 1}, {"b": 2}], [{"a": 3}, {"b": 4}]),
    SETS: ([{1: {1, 2}}, {2: {3}}], [{1: {4}}, {2: hg.REMOVE}]),
    PAIRS: ([{1: {"a": 1, "b": 2}}, {2: {"a": 3, "b": 4}}], [{1: {"a": 5}}, {2: hg.REMOVE}]),
}


def add_pair(x: PAIR, y: PAIR) -> PAIR:
    return {"a": x.a.value + y.a.value, "b": x.b.value + y.b.value}


add_pair.__module__ = MODULE
add_pair = hg.compute_node(add_pair)


INT = hg.TS[int]
RESULT, MAP_RESULT = hg.TSB[hg.TryExceptResult[INT]], hg.TSB[hg.TryExceptTsdMapResult[int, DICT]]
CHOICE = hg.TSB[hg.BoolResult[INT]]
DAYS[INT] = ([1, 2], [3, 4])


def result(ts: INT) -> RESULT:
    return {"out": ts.value * 2}


def results(ts: INT) -> hg.TSD[int, RESULT]:
    return {ts.value: {"out": ts.value}}


def total(ts: hg.TSD[int, RESULT]) -> INT:
    return sum(value.out.value for value in ts.values())


def map_result(ts: DICT) -> MAP_RESULT:
    return {"out": ts.delta_value}


def choice(ts: hg.REF[INT], odd: hg.TS[bool]) -> CHOICE:
    nothing = hg.TimeSeriesReference.make()
    return {"true": ts.value, "false": nothing} if odd.value else {"true": nothing, "false": ts.value}


def when_true(ts: CHOICE) -> hg.REF[INT]:
    return ts["true"].value


def is_odd(ts: INT) -> hg.TS[bool]:
    return ts.value % 2 == 1


for _function in (result, results, total, map_result, choice, when_true, is_odd):
    _function.__module__ = MODULE
result, results, total, map_result, choice, when_true, is_odd = map(
    hg.compute_node, (result, results, total, map_result, choice, when_true, is_odd))


def _zero():
    return PAIR.from_ts(a=hg.const(0), b=hg.const(0))


# name: input shape, output shape, what the component holds
CASES = {
    f"{name}-{shape_name}": (shape, shape, op)
    for name, op in {
        "take": lambda x: hg.take(x, 3),
        "take-time": lambda x: hg.take(x, timedelta(microseconds=2)),
        "drop": lambda x: hg.drop(x, 1),
        "python-pass-through": lambda x: pass_through_node(x),
    }.items()
    for shape_name, shape in {"set": SET, "dict": DICT, "list": LIST, "bundle": PAIR}.items()
} | {
    "dedup-set": (SET, SET, lambda x: hg.dedup(x)),
    "set-plus-item": (SET, SET, lambda x: x + hg.const(9)),
    "set-minus-item": (SET, SET, lambda x: x - hg.const(2)),
    "keys-where-true": (FLAGS, SET, lambda x: keys_where_true[int](x)),
    "where-true": (FLAGS, FLAGS, lambda x: where_true[int](x)),
    "mapped-take": (SETS, SETS, lambda x: hg.map_(lambda v: hg.take(v, 5), x)),
    # A zero made of parts goes through the native pass_through_node.
    "native-pass-through": (PAIRS, PAIR, lambda x: hg.reduce(add_pair, x, _zero())),
    # The names of these results have their type arguments since hgraph#2605.
    "try-except-result": (INT, RESULT, lambda x: result(x)),
    "try-except-results-by-key": (INT, INT, lambda x: total(results(x))),
    "try-except-map-result": (DICT, DICT, lambda x: map_result(x).out),
    "bool-result": (INT, INT, lambda x: hg.merge(choice(x, is_odd(x))["true"], x)),
    "bool-result-input": (INT, INT, lambda x: hg.merge(when_true(choice(x, is_odd(x))), x)),
    # pass_through_node reads the values that the references name, so its bundle
    # has a name derived from that of the result.
    "bool-result-values": (INT, INT, lambda x: hg.merge(pass_through_node(choice(x, is_odd(x)))["true"], x)),
    # Loaded all along: these show that the fixture is sound.
    "difference-dict": (DICT, DICT, lambda x: x - hg.filter_(hg.valid(x), x)),
    "filter-set": (SET, SET, lambda x: hg.filter_(hg.valid(x), x)),
}


def _run(name, events, start, store=None, key=None, previous=None):
    in_tp, out_tp, op = CASES[name]

    @hg.generator
    def source() -> in_tp:
        for index, event in enumerate(events):
            yield hg.MIN_ST + (start + index) * hg.MIN_TD, event

    @hg.component(recordable_id="released")
    def released(x: in_tp) -> out_tp:
        return op(x)

    @hg.graph
    def application() -> out_tp:
        return released(source())

    with hg.GlobalState() as state:
        if store is not None:
            persistence.configure_component_recovery(
                store, "released", key, previous, revision="1", global_state=state)
        out = list(hg.eval_node(
            application, __start_time__=hg.MIN_ST + start * hg.MIN_TD,
            __end_time__=hg.MIN_ST + (start + len(events)) * hg.MIN_TD) or ())
    return out + [None] * (len(events) - len(out))


@pytest.mark.parametrize("name", CASES)
def test_an_image_of_0_9_41_loads(tmp_path, name):
    first, second = DAYS[CASES[name][0]]
    (tmp_path / "day-1").write_bytes(base64.b64decode(json.loads(IMAGES.read_text())[name]))
    store = persistence.ComponentCheckpointStore(tmp_path)

    resumed = _run(name, second, len(first), store, "day-2", "day-1")

    assert resumed == _run(name, first + second, 0)[len(first):]


def test_a_released_name_does_not_stand_for_another_specialization(tmp_path, monkeypatch):
    """Both were called ``TryExceptResult``, and only the fields tell them apart."""
    other = hg.TSB[hg.TryExceptResult[hg.TS[str]]]

    def result(ts: INT) -> other:
        return {"out": str(ts.value)}

    result.__module__ = MODULE
    node = hg.compute_node(result)
    monkeypatch.setitem(CASES, "try-except-result", (INT, other, lambda x: node(x)))
    (tmp_path / "day-1").write_bytes(base64.b64decode(json.loads(IMAGES.read_text())["try-except-result"]))

    with pytest.raises(Exception, match="component checkpoint"):
        _run("try-except-result", [3, 4], 2, persistence.ComponentCheckpointStore(tmp_path), "day-2", "day-1")


def write_images(path, directory):
    images = {}
    for name, (shape, _, _) in CASES.items():
        store = persistence.ComponentCheckpointStore(Path(directory) / name)
        _run(name, DAYS[shape][0], 0, store, "day-1")
        images[name] = base64.b64encode((Path(directory) / name / "day-1").read_bytes()).decode()
    Path(path).write_text(json.dumps(images, indent=1) + "\n")


if __name__ == "__main__":
    import tempfile

    with tempfile.TemporaryDirectory() as scratch:
        write_images(sys.argv[1], scratch)
