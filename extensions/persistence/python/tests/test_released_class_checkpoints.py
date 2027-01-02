"""Images that the published 0.9.43 wrote with a class registered between two
equal scalars (hgraph#2665).

A class is registered when hgraph first sees it. Each case uses one scalar
twice, and a value of a class that hgraph has not seen between them. 0.9.43 gave
the two scalars one node in most forms. Those images load. In the forms of
``REFUSED`` it gave them two nodes, and equal scalars have one now, so the image
is of another graph and is refused before anything is restored: the list is in
component_recovery_plan.md.

``released_checkpoints_0_9_43.json`` holds the first day of each case. NEVER
write it again from the current code. To add a case, install hgraph and
hgraph-persistence 0.9.43 and run this file with a path, and with the names of
the cases for only some of them.
"""
import base64
import dataclasses
import functools
import json
import sys
from itertools import count
from pathlib import Path

import hgraph as hg
import hgraph_persistence as persistence

IMAGES = Path(__file__).with_name("released_checkpoints_0_9_43.json")

# A class and a node sign their module, and this file has another name as a script.
MODULE = "released_class_checkpoints"
COMPONENT = "released-classes"


@dataclasses.dataclass(frozen=True)
class Rate(hg.CompoundScalar):
    __module__ = MODULE

    n: int = 0


@dataclasses.dataclass(frozen=True)
class NamedRate(Rate):
    __module__ = MODULE

    name: str = ""


@dataclasses.dataclass(frozen=True)
class RateHolder(hg.CompoundScalar):
    __module__ = MODULE

    rate: Rate = None


@dataclasses.dataclass(frozen=True)
class Holder(hg.CompoundScalar):
    __module__ = MODULE

    rate: Rate = None


@dataclasses.dataclass(frozen=True)
class NamedHolder(Holder):
    __module__ = MODULE

    name: str = ""


@dataclasses.dataclass(frozen=True)
class Env(hg.CompoundScalar):
    __module__ = MODULE

    holder: Holder = None


@dataclasses.dataclass(frozen=True)
class SetHolder(hg.CompoundScalar):
    __module__ = MODULE

    members: frozenset[Rate] = frozenset()


@dataclasses.dataclass(frozen=True)
class DictHolder(hg.CompoundScalar):
    __module__ = MODULE

    by_rate: dict[Rate, int] = dataclasses.field(default_factory=dict)


@dataclasses.dataclass(frozen=True)
class RowHolder(hg.CompoundScalar):
    __module__ = MODULE

    row: tuple[Rate, ...] = ()


@dataclasses.dataclass(frozen=True)
class NameHolder(hg.CompoundScalar):
    __module__ = MODULE

    by_name: dict[str, Rate] = dataclasses.field(default_factory=dict)


@dataclasses.dataclass(frozen=True)
class Plain:
    """No CompoundScalar: hgraph keeps the object, and Python compares it."""
    __module__ = MODULE

    rate: Rate = None
    note: str = dataclasses.field(default="", compare=False)


@dataclasses.dataclass(frozen=True, eq=False)
class Custom:
    __module__ = MODULE

    rate: Rate
    note: str

    def __eq__(self, other):
        return type(other) is Custom and self.rate == other.rate

    def __hash__(self):
        return hash(self.rate)


EVALUATED = []


def used(ts: hg.TS[int], value: object) -> hg.TS[int]:
    EVALUATED.append(value)
    return ts.value


def used_holder(ts: hg.TS[int], value: RateHolder) -> hg.TS[int]:
    EVALUATED.append(value)
    return ts.value


def used_constant(ts: hg.TS[int], value: hg.TS[hg.SCALAR]) -> hg.TS[int]:
    EVALUATED.append(value.value)
    return ts.value


for _function in (used, used_holder, used_constant):
    _function.__module__ = MODULE
used, used_holder, used_constant = (
    hg.compute_node(used),
    hg.compute_node(used_holder),
    hg.compute_node(used_constant),
)


def scalar(value):
    return lambda ts: used(ts, value())


def holder_scalar(value):
    return lambda ts: used_holder(ts, value())


def constant(value, tp):
    return lambda ts: used_constant(ts, hg.const(value(), hg.TS[tp]))


def _make_late_rate_factory():
    _run("class", [1], 0)
    EVALUATED.clear()
    return functools.cache(lambda: dataclasses.make_dataclass(
        "LateRate", [("extra", int, 0)], bases=(Rate,), frozen=True, module=MODULE))


def late_subclass():
    """A subclass that is defined while the graph is wired, after a value of its
    base was converted. Detached scalars preserve the subclass and sign it, so
    a 0.9.43 image that sliced it to the base is refused (hgraph#2665)."""
    late = _make_late_rate_factory()
    return scalar(lambda: (RateHolder(late()(3, 4)),))


def late_subclass_object():
    """Ruling A (object-typed): Holder(Late(3, 4)) typed object."""
    late = _make_late_rate_factory()
    return scalar(lambda: RateHolder(late()(3, 4)))


def late_subclass_typed():
    """Ruling A (typed): Holder(Late(3, 4)) typed RateHolder."""
    late = _make_late_rate_factory()
    return holder_scalar(lambda: RateHolder(late()(3, 4)))


def unlike(first, second):
    """Two scalars that Python calls equal, and that differ in a field."""
    values = [first, second]
    return lambda ts: used(ts, values.pop(0))


LOADED = {
    "class": lambda: scalar(lambda: RateHolder(Rate(3))),
    "tuple": lambda: scalar(lambda: (RateHolder(Rate(3)),)),
    "list-of-tuple": lambda: scalar(lambda: [(RateHolder(Rate(3)),)]),
    "dict-key": lambda: scalar(lambda: {(RateHolder(Rate(3)),): 1}),
    "dict-key-and-float": lambda: scalar(lambda: {(RateHolder(Rate(3)),): 1.5}),
    "dict-value": lambda: scalar(lambda: {1: (RateHolder(Rate(3)),)}),
    "set": lambda: scalar(lambda: frozenset({(RateHolder(Rate(3)),), (RateHolder(Rate(4)),)})),
    "tuple-of-field-set": lambda: scalar(lambda: (SetHolder(frozenset({Rate(3)})),)),
    "nested-key": lambda: scalar(lambda: {(Env(Holder(Rate(3))),): 1}),
    "nested-tuple": lambda: scalar(lambda: (Env(Holder(Rate(3))),)),
    "constant-class": lambda: constant(lambda: RateHolder(Rate(3)), RateHolder),
    "constant-tuple": lambda: constant(lambda: (RateHolder(Rate(3)),), tuple[RateHolder, ...]),
    "row": lambda: scalar(lambda: RowHolder((Rate(3),))),
    "tuple-of-row": lambda: scalar(lambda: (RowHolder((Rate(3),)),)),
    "by-name": lambda: scalar(lambda: NameHolder({"a": Rate(3)})),
    "constant-dict-of-row": lambda: constant(lambda: {"a": RowHolder((Rate(3),))}, dict[str, RowHolder]),
    "plain": lambda: scalar(lambda: Plain(Rate(3), "p")),
}
REFUSED = {
    "constant-set": lambda: constant(lambda: frozenset({RateHolder(Rate(3))}), frozenset[RateHolder]),
    "constant-dict-key": lambda: constant(lambda: {RateHolder(Rate(3)): 1}, dict[RateHolder, int]),
    "constant-field-set": lambda: constant(lambda: SetHolder(frozenset({Rate(3)})), SetHolder),
    "constant-field-dict-key": lambda: constant(lambda: DictHolder({Rate(3): 1}), DictHolder),
    "field-set": lambda: scalar(lambda: SetHolder(frozenset({Rate(3)}))),
    "field-dict-key": lambda: scalar(lambda: DictHolder({Rate(3): 1})),
    "constant-nested": lambda: constant(lambda: Env(Holder(Rate(3))), Env),
    "nested": lambda: scalar(lambda: Env(Holder(Rate(3)))),
    "dict-of-row": lambda: scalar(lambda: {"a": RowHolder((Rate(3),))}),
    "set-of-row": lambda: scalar(lambda: frozenset({RowHolder((Rate(3),))})),
    "dict-of-by-name": lambda: scalar(lambda: {"a": NameHolder({"a": Rate(3)})}),
    "plain-not-compared": lambda: unlike(Plain(Rate(3), "p"), Plain(Rate(3), "q")),
    "plain-custom-eq": lambda: unlike(Custom(Rate(3), "p"), Custom(Rate(3), "q")),
    "late-subclass": late_subclass,
    "late-subclass-object": late_subclass_object,
    "late-subclass-typed": late_subclass_typed,
    "tuple-of-child": lambda: scalar(lambda: (RateHolder(NamedRate(3, "x")),)),
    "dict-of-rate": lambda: scalar(lambda: {"a": Rate(3)}),
    "constant-set-rate": lambda: constant(lambda: frozenset({Rate(3)}), frozenset[Rate]),
}
LOCATION = {
    "constant-set": "RateHolder.rate",
    "constant-dict-key": "RateHolder.rate",
    "constant-field-set": "SetHolder.members",
    "constant-field-dict-key": "DictHolder.by_rate",
    "field-set": "SetHolder.members",
    "field-dict-key": "DictHolder.by_rate",
    "constant-nested": "Env.holder",
    "nested": "Env.holder",
    "dict-of-row": "RowHolder.row",
    "set-of-row": "RowHolder.row",
    "dict-of-by-name": "NameHolder.by_name",
    "plain-not-compared": "Plain.note",
    "plain-custom-eq": "Custom",
    "late-subclass": "RateHolder.rate",
    "late-subclass-object": "RateHolder.rate",
    "late-subclass-typed": "RateHolder.rate",
    "tuple-of-child": "RateHolder.rate",
    "dict-of-rate": f"{MODULE}::Rate.",
    "constant-set-rate": f"{MODULE}::Rate.",
}
CASES = LOADED | REFUSED
_REGISTRATIONS = count()


def _class_of(name):
    """The same module, name and fields give the same registered schema."""
    return dataclasses.make_dataclass(
        "Between" + "".join(part.title() for part in name.split("-")),
        [("label", str, dataclasses.field(default="x"))], bases=(hg.CompoundScalar,), frozen=True, module=MODULE)


def _run(name, events, start, store=None, key=None, previous=None):
    use, between = CASES[name](), _class_of(name)

    @hg.generator
    def source() -> hg.TS[int]:
        for index, event in enumerate(events):
            yield hg.MIN_ST + (start + index) * hg.MIN_TD, event

    @hg.component(recordable_id=COMPONENT)
    def component(ts: hg.TS[int]) -> hg.TS[int]:
        first = use(ts)
        beside = used(ts, between("hi"))
        # The signed class must keep its name across days. On a second wiring
        # it is already registered, so also register a fresh type off the graph.
        _ = hg.TS[_class_of(f"fresh-{next(_REGISTRATIONS)}")]
        return first + beside + use(ts)

    @hg.graph
    def application() -> hg.TS[int]:
        return component(source())

    with hg.GlobalState() as state:
        if store is not None:
            persistence.configure_component_recovery(
                store, COMPONENT, key, previous, revision="1", global_state=state)
        return list(hg.eval_node(
            application, __start_time__=hg.MIN_ST + start * hg.MIN_TD,
            __end_time__=hg.MIN_ST + (start + len(events)) * hg.MIN_TD))


def write_images(path, directory, names):
    images = {}
    for name in names:
        store = persistence.ComponentCheckpointStore(Path(directory) / name)
        assert _run(name, [1, 2], 0, store, "day-1") == [3, 6]
        images[name] = base64.b64encode((Path(directory) / name / "day-1").read_bytes()).decode()
    Path(path).write_text(json.dumps(images, indent=1) + "\n")


if __name__ == "__main__":
    import tempfile

    with tempfile.TemporaryDirectory() as scratch:
        write_images(sys.argv[1], scratch, sys.argv[2:] or CASES)
    sys.exit()


import pytest  # noqa: E402


def _released(tmp_path, name):
    (tmp_path / "day-1").write_bytes(base64.b64decode(json.loads(IMAGES.read_text())[name]))
    return persistence.ComponentCheckpointStore(tmp_path)


@pytest.mark.parametrize("name", LOADED)
def test_an_image_of_0_9_43_loads_with_a_class_registered_between(tmp_path, name):
    assert _run(name, [3, 4], 2, _released(tmp_path, name), "day-2", "day-1") == [9, 12]


@pytest.mark.parametrize("name", REFUSED)
def test_a_scalar_that_0_9_43_kept_apart_is_refused_by_name(tmp_path, name):
    """The operator's decision on hgraph#2665."""
    store = _released(tmp_path, name)
    EVALUATED.clear()

    with pytest.raises(RuntimeError, match=(
            f"the image of '{COMPONENT}' cannot be loaded into component '{COMPONENT}'.*Nothing was restored.*"
            "Start without the image")) as error:
        _run(name, [3, 4], 2, store, "day-2", "day-1")
    assert LOCATION[name] in str(error.value)
    assert EVALUATED == []
    assert not store.contains("day-2")

    # What the message tells the user to do.
    assert _run(name, [3, 4], 2, store, "day-2") == [9, 12]
    assert _run(name, [5], 4, store, "day-3", "day-2") == [15]


@pytest.mark.parametrize("name", CASES)
def test_a_present_image_loads_with_a_class_registered_between(tmp_path, name):
    store = persistence.ComponentCheckpointStore(tmp_path)

    assert _run(name, [1, 2], 0, store, "day-1") == [3, 6]
    assert _run(name, [3, 4], 2, store, "day-2", "day-1") == [9, 12]
