"""Compare 7,476 scalars using separate release and development installations.

Use a new directory for each comparison. Pass a multiprocessing start method
to override the default of spawn.

A component uses each scalar twice, and between the two a value of a class that
hgraph has not seen. The scalars are 14 values in up to three of 10 containers.

    released/python compare_released_scalars.py write DIR WORKERS [START_METHOD]
    present/python  compare_released_scalars.py load DIR WORKERS [START_METHOD]
    python          compare_released_scalars.py report DIR

``write`` stores one image of each scalar, and ``load`` runs it without that image
and then with it. Each trial gets its own process, including the two trials
of a load. No worker inherits a registration of Between from another trial.
"""
import collections
import dataclasses
import itertools
import json
import logging
import multiprocessing
import shutil
import sys
import tempfile
from pathlib import Path

MODULE = COMPONENT = "grid"


def report(directory):
    results = {mode: json.loads((directory / f"{mode}.results.json").read_text())
               for mode in ("write", "load")}
    assert len(results["write"]) == 7476
    assert results["write"].keys() == results["load"].keys()
    rows = {name: (released, *results["load"][name]) for name, released in results["write"].items()}
    print(f"{len(rows)} scalars: released | present | present with the released image")
    for row, number in collections.Counter(rows.values()).most_common():
        print(f"{number:6} {' | '.join(row)}")
    refused = [name for name, row in rows.items() if row[0].startswith("right") and row[2] == "image refused"]
    print(f"{len(refused)} right in the released hgraph with an image that is refused:")
    for (leaf, box), number in sorted(collections.Counter(
            (name.split(":")[0], name.split(":")[1].split("/")[0]) for name in refused).items()):
        print(f"{number:6} {leaf} directly in {box}")


if __name__ == "__main__" and sys.argv[1] == "report":
    report(Path(sys.argv[2]))
    sys.exit()

import hgraph as hg  # noqa: E402
import hgraph_persistence as persistence  # noqa: E402


def _class(class_name, base=hg.CompoundScalar, /, *, frozen=True, **fields):
    return dataclasses.make_dataclass(
        class_name, [(field, tp, dataclasses.field(default=None)) for field, tp in fields.items()],
        bases=(base,), frozen=frozen, module=MODULE)


Rate = _class("Rate", n=int)
NamedRate = _class("NamedRate", Rate, name=str)
RateHolder = _class("RateHolder", rate=Rate)
Holder = _class("Holder", rate=Rate)
NamedHolder = _class("NamedHolder", Holder, name=str)
Env = _class("Env", holder=Holder)
Leaf = _class("Leaf", x=float)
DictKey = _class("DictKey", by=dict[Rate, int])
DictValue = _class("DictValue", by=dict[str, Rate])
SetField = _class("SetField", members=frozenset[Rate])
Open = _class("Open", frozen=False, rate=Rate)
OpenLeaf = _class("OpenLeaf", frozen=False, x=float)

HASHABLE = {
    "base": lambda: Rate(3),
    "child": lambda: NamedRate(3, "x"),
    "holder": lambda: RateHolder(Rate(3)),
    "holder-child": lambda: RateHolder(NamedRate(3, "x")),
    "leaf": lambda: Leaf(1.5),
    "nested": lambda: Env(Holder(Rate(3))),
    "set-field": lambda: SetField(frozenset({Rate(3)})),
}
UNHASHABLE = {
    "dict-key-field": lambda: DictKey({Rate(3): 1}),
    "dict-value-field": lambda: DictValue({"a": Rate(3)}),
    "dict-value-field-child": lambda: DictValue({"a": NamedRate(3, "x")}),
    "dict-key-field-child": lambda: DictKey({NamedRate(3, "x"): 1}),
    "open": lambda: Open(Rate(3)),
    "open-child": lambda: Open(NamedRate(3, "x")),
    "open-leaf": lambda: OpenLeaf(1.5),
}
BOXES = {
    "tuple": lambda x: (x,),
    "mixed-tuple": lambda x: (x, 1),
    "frozenset": lambda x: frozenset({x}),
    "set": lambda x: {x},
    "dict-key": lambda x: {x: 1},
    "dict-value": lambda x: {"a": x},
    "list": lambda x: [x],
    "pair": lambda x: [x, x],
    "dict-list": lambda x: {"a": [x]},
    "two-values": lambda x: {"a": x, "b": x},
}


def cases():
    """The name of each scalar that Python can build, and a function that builds it."""
    for leaves, leaf_hashable in ((HASHABLE, True), (UNHASHABLE, False)):
        for leaf, make in leaves.items():
            for depth in (1, 2, 3):
                for boxes in itertools.product(BOXES, repeat=depth):  # innermost first
                    hashable = leaf_hashable
                    for box in boxes:
                        if box in ("frozenset", "set", "dict-key") and not hashable:
                            break
                        hashable = box == "frozenset" or hashable and box in ("tuple", "mixed-tuple")
                    else:
                        yield f"{leaf}:{'/'.join(boxes)}", lambda make=make, boxes=boxes: _boxed(make(), boxes)


def _boxed(value, boxes):
    for box in boxes:
        value = BOXES[box](value)
    return value


RECEIVED = []


def used(ts: hg.TS[int], value: object) -> hg.TS[int]:
    RECEIVED.append(value)
    return ts.value


used.__module__ = MODULE
used = hg.compute_node(used)


def _run(number, make, day, store, key=None, previous=None):
    Between = _class(f"Between{number}", label=str)

    @hg.generator
    def source() -> hg.TS[int]:
        yield hg.MIN_ST + day * hg.MIN_TD, day + 1

    @hg.component(recordable_id=COMPONENT)
    def component(ts: hg.TS[int]) -> hg.TS[int]:
        first, beside = used(ts, make()), used(ts, Between("hi"))
        return first + beside + used(ts, make())

    @hg.graph
    def application() -> hg.TS[int]:
        return component(source())

    RECEIVED.clear()
    try:
        with hg.GlobalState() as state:
            if key is not None:
                persistence.configure_component_recovery(
                    store, COMPONENT, key, previous, revision="1", global_state=state)
            result = list(hg.eval_node(
                application, __start_time__=hg.MIN_ST + day * hg.MIN_TD,
                __end_time__=hg.MIN_ST + (day + 1) * hg.MIN_TD))
    except Exception as error:
        if previous is not None:
            if "component checkpoint" not in str(error) or RECEIVED:
                raise
            return "image refused"
        return "scalar refused"
    values = [value for value in RECEIVED if type(value) is not Between]
    right = result == [3 * (day + 1)] and bool(values) and all(value == make() for value in values)
    return f"{'right' if right else 'wrong'}, {len(values)} node{'s' * (len(values) > 1)}"


CASES = list(cases())


def trial(args):
    mode, directory, number = args
    logging.disable(logging.CRITICAL)
    _, make = CASES[number]
    images = directory / "images" / str(number)
    if mode == "write":
        return _run(number, make, 0, persistence.ComponentCheckpointStore(images), "day-1")
    if mode == "restore":
        # Never add a day-2 to the baseline. A repeat or a control run would
        # then fail on the existing output before it even attempted restore.
        with tempfile.TemporaryDirectory(dir=directory) as scratch:
            shutil.copyfile(images / "day-1", Path(scratch) / "day-1")
            store = persistence.ComponentCheckpointStore(Path(scratch))
            return _run(number, make, 1, store, "day-2", "day-1")
    return _run(number, make, 1, None)


def main(mode, directory, workers, start_method="spawn"):
    if mode == "write":
        (directory / "images").mkdir(parents=True)
    elif not (directory / "write.results.json").is_file():
        raise ValueError("Run write with the released installation first")
    # The parent never wires a graph. Even with fork each worker starts
    # with the initial registry. Retire the worker after exactly one trial.
    context = multiprocessing.get_context(start_method)
    with context.Pool(workers, maxtasksperchild=1) as pool:
        def run(kind, numbers):
            return pool.imap(trial, ((kind, directory, i) for i in numbers), chunksize=1)

        numbers = range(len(CASES))
        if mode == "write":
            results = {name: result for (name, _), result in zip(CASES, run(mode, numbers), strict=True)}
        elif mode == "load":
            alone = list(run("alone", numbers))
            saved = [i for i in numbers if (directory / "images" / str(i) / "day-1").exists()]
            restored = dict(zip(saved, run("restore", saved), strict=True))
            results = {name: (alone[i], restored.get(i, "no image")) for i, (name, _) in enumerate(CASES)}
        else:
            raise ValueError(mode)
    (directory / f"{mode}.results.json").write_text(json.dumps(results))


if __name__ == "__main__":
    main(sys.argv[1], Path(sys.argv[2]), int(sys.argv[3]), *sys.argv[4:])
