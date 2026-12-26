"""Results do not depend on when a scalar was converted (hgraph#2665).

A class is registered when hgraph first sees it, and each new class can change
the memory layout of the values of others. Equality, lookup and node sharing go
by the class and the values, never by that layout. A class registers once in a
process, so each test makes its own.
"""
import dataclasses
from itertools import count

import hgraph as hg
import pytest
from hgraph.test import eval_node

_NUMBER = count()


def _class(base=hg.CompoundScalar, /, **fields):
    """A frozen dataclass that hgraph has not seen, with a default for each field."""
    return dataclasses.make_dataclass(
        f"Fresh{next(_NUMBER)}",
        [(name, tp, dataclasses.field(default=None)) for name, tp in fields.items()],
        bases=(base,) if base is not None else (), frozen=True, module=__name__)


class _Family:
    """``Env(holder: Holder(rate: Rate))``, where Rate and Holder have a subclass."""

    def __init__(self):
        self.Rate = _class(n=int)
        self.NamedRate = _class(self.Rate, name=str)
        self.RateHolder = _class(rate=self.Rate)
        self.Holder = _class(rate=self.Rate)
        self.NamedHolder = _class(self.Holder, name=str)
        self.Env = _class(holder=self.Holder)
        self.SetHolder = _class(members=frozenset[self.Rate])
        self.DictHolder = _class(by_rate=dict[self.Rate, int])
        self.unseen = _class(label=str)


@hg.compute_node
def _use(ts: hg.TS[int], value: object) -> hg.TS[int]:
    return ts.value


@hg.compute_node(valid=())
def _nodes(a: hg.TIME_SERIES_TYPE, unseen: hg.TS[int], b: hg.TIME_SERIES_TYPE, _node: hg.NODE = None) -> hg.TS[int]:
    return len(list(_node.graph.nodes))


def _node_count(first, second, unseen):
    """The nodes of a graph with ``first``, a use of an unseen class, and ``second``."""
    @hg.graph
    def application(ts: hg.TS[int]) -> hg.TS[int]:
        a = first(ts)
        between = _use(ts, unseen)
        return _nodes(a, between, second(ts))

    (result,) = eval_node(application, [1])
    return result


# The input, the use of the unseen class, _nodes and the output; and the scalar.
SHARED, NOT_SHARED = 5, 6

_VALUES = {
    "class": lambda f, n: f.RateHolder(f.Rate(n)),
    "subclass": lambda f, n: f.RateHolder(f.NamedRate(n, "x")),
    "tuple": lambda f, n: (f.RateHolder(f.Rate(n)),),
    "list": lambda f, n: [(f.RateHolder(f.NamedRate(n, "x")),)],
    "dict-key": lambda f, n: {(f.RateHolder(f.Rate(n)),): 1},
    "dict-key-and-float": lambda f, n: {(f.RateHolder(f.Rate(n)),): 1.5},
    "dict-value": lambda f, n: {1: (f.RateHolder(f.Rate(n)),)},
    "set": lambda f, n: frozenset({(f.RateHolder(f.Rate(n)),), (f.RateHolder(f.Rate(9)),)}),
    "nested-field": lambda f, n: {(f.Env(f.Holder(f.Rate(n))),): 1},
    "nested-subclass-field": lambda f, n: f.Env(f.NamedHolder(f.NamedRate(n, "x"), "y")),
    "field-set": lambda f, n: f.SetHolder(frozenset({f.Rate(n)})),
    "field-dict-key": lambda f, n: f.DictHolder({f.Rate(n): 1}),
}


@pytest.mark.parametrize("make", _VALUES.values(), ids=_VALUES)
def test_equal_scalars_share_one_node_with_a_class_registered_between(make):
    family = _Family()
    assert _node_count(lambda ts: _use(ts, make(family, 3)), lambda ts: _use(ts, make(family, 3)),
                       family.unseen("hi")) == SHARED


@pytest.mark.parametrize("make", _VALUES.values(), ids=_VALUES)
def test_other_scalars_have_two_nodes_with_a_class_registered_between(make):
    family = _Family()
    assert _node_count(lambda ts: _use(ts, make(family, 3)), lambda ts: _use(ts, make(family, 4)),
                       family.unseen("hi")) == NOT_SHARED


@pytest.mark.parametrize("value, tp", [
    pytest.param(lambda f: f.Holder(f.Rate(3)), lambda f: f.Holder, id="holder"),
    pytest.param(lambda f: f.Env(f.Holder(f.Rate(3))), lambda f: f.Env, id="nested-field"),
    pytest.param(lambda f: frozenset({f.RateHolder(f.Rate(3))}), lambda f: frozenset[f.RateHolder], id="set"),
    pytest.param(lambda f: {f.RateHolder(f.Rate(3)): 1}, lambda f: dict[f.RateHolder, int], id="dict-key"),
])
def test_equal_typed_constants_share_one_node_with_a_class_registered_between(value, tp):
    """C++ dispatch binds each const against the snapshot in effect at the call."""
    family = _Family()
    constant = lambda ts: hg.const(value(family), hg.TS[tp(family)])  # noqa: E731
    assert _node_count(constant, constant, family.unseen("hi")) == SHARED


def test_a_scalar_of_a_subclass_does_not_share_the_node_of_its_base():
    family = _Family()
    Rate, NamedRate = family.Rate, _class(family.Rate)
    assert _node_count(lambda ts: _use(ts, family.RateHolder(Rate(3))),
                       lambda ts: _use(ts, family.RateHolder(NamedRate(3))),
                       family.unseen("hi")) == NOT_SHARED


def test_keys_of_two_classes_with_equal_fields_do_not_share_a_node():
    """A named and an unnamed class: their values are equal, sets of them are not."""
    Named, unnamed = _class(x=int), hg.compound_scalar(x=int)
    for first, second in ((Named, unnamed), (unnamed, Named)):
        assert _node_count(lambda ts: _use(ts, {first(x=1): 0.0}), lambda ts: _use(ts, {second(x=1): 0.0}),
                           _class(label=str)("hi")) == NOT_SHARED


@pytest.mark.parametrize("constant", [False, True], ids=["node", "constant"])
@pytest.mark.parametrize("make", _VALUES.values(), ids=_VALUES)
def test_eq_of_equal_values_with_a_class_registered_between(make, constant):
    """A constant is converted while the graph is wired, before the unseen class
    is registered, and the value of a node while the graph runs."""
    family = _Family()

    @hg.compute_node
    def lhs(ts: hg.TS[int]) -> hg.TS[object]:
        return make(family, 3)

    @hg.compute_node
    def rhs(ts: hg.TS[int]) -> hg.TS[object]:
        return {1: _class(label=str)("hi"), 2: make(family, 3), 3: make(family, 4)}[ts.value]

    @hg.graph
    def application(ts: hg.TS[int]) -> hg.TS[bool]:
        first = hg.const(make(family, 3), hg.TS[object]) if constant else lhs(ts)
        return hg.eq_(first, rhs(_use(ts, family.unseen("hi"))))

    assert eval_node(application, [1, 2, 3]) == [False, True, False]


@pytest.mark.parametrize("hold", [
    pytest.param(lambda item: frozenset({item}), id="set"),
    pytest.param(lambda item: item, id="tuple"),
])
@pytest.mark.parametrize("default", [False, True])
def test_switch_finds_its_case_with_a_class_registered_between(hold, default):
    family = _Family()
    first, second = (hold((family.RateHolder(family.Rate(n)),)) for n in (3, 4))

    @hg.compute_node
    def key(ts: hg.TS[int]) -> hg.TS[object]:
        return hold((family.RateHolder(family.Rate(ts.value)),))

    cases = [(first, lambda v: v + 10), (second, lambda v: _use(v, family.unseen("hi")) + 20)]
    if default:
        cases.append((hg.DEFAULT, lambda v: v))

    @hg.graph
    def application(ts: hg.TS[int]) -> hg.TS[int]:
        return hg.switch_(key(ts), dict(cases), ts)

    assert eval_node(application, [3, 4, 3]) == [13, 24, 13]


def _received(value):
    received = []

    @hg.compute_node
    def receive(ts: hg.TS[int], c: object) -> hg.TS[int]:
        received.append(c)
        return ts.value

    @hg.graph
    def application(ts: hg.TS[int]) -> hg.TS[int]:
        return receive(ts, value)

    assert eval_node(application, [1]) == [1]
    return received


@pytest.mark.parametrize("own_eq", [False, True])
def test_two_plain_dataclass_values_are_compared_by_python(own_eq):
    """hgraph keeps the object of a plain dataclass, and Python's ``==`` decides
    in one layout. It decides in two layouts as well."""
    Rate = _class(n=int)
    _class(Rate, name=str)

    if own_eq:
        class Mixin:
            def __eq__(self, other):
                return type(other) is type(self) and self.rate == other.rate

            def __hash__(self):
                return hash(self.rate)

        Plain = dataclasses.make_dataclass(
            f"Fresh{next(_NUMBER)}", [("rate", Rate), ("note", str)], bases=(Mixin,), frozen=True, eq=False,
            module=__name__)
    else:
        Plain = dataclasses.make_dataclass(
            f"Fresh{next(_NUMBER)}", [("rate", Rate), ("note", str, dataclasses.field(compare=False))], frozen=True,
            module=__name__)
    assert Plain(Rate(1), "p") == Plain(Rate(1), "q")
    unseen = _class(label=str)("hi")

    @hg.compute_node
    def rhs(ts: hg.TS[int]) -> hg.TS[object]:
        return [unseen, Plain(Rate(1), "q"), Plain(Rate(2), "q")][ts.value]

    @hg.graph
    def application(ts: hg.TS[int]) -> hg.TS[bool]:
        return hg.eq_(hg.const(Plain(Rate(1), "p"), hg.TS[object]), rhs(ts))

    assert eval_node(application, [0, 1, 2]) == [False, True, False]
    assert _node_count(lambda ts: _use(ts, Plain(Rate(1), "p")), lambda ts: _use(ts, Plain(Rate(1), "q")),
                       _class(label=str)("hi")) == SHARED


def test_python_equality_exception_crosses_any_between_layouts():
    family = _Family()

    @dataclasses.dataclass(frozen=True, eq=False)
    class Explosive:
        rate: family.Rate

        def __eq__(self, other):
            raise ValueError("equality failed between layouts")

        def __hash__(self):
            return hash(self.rate)

    @hg.compute_node
    def rhs(ts: hg.TS[int]) -> hg.TS[object]:
        return Explosive(family.Rate(ts.value))

    @hg.graph
    def application(ts: hg.TS[int]) -> hg.TS[bool]:
        first = hg.const(Explosive(family.Rate(3)), hg.TS[object])
        return hg.eq_(first, rhs(_use(ts, family.unseen("hi"))))

    with pytest.raises(Exception, match="equality failed between layouts"):
        eval_node(application, [3])


@pytest.mark.parametrize("base", [None, hg.CompoundScalar], ids=["plain", "compound"])
def test_bundles_of_time_series_are_compared_by_their_fields(base):
    """The value of a ``TSB[Plain]`` has the schema of a plain dataclass and no
    Python object: both sides are views of one node input, at two offsets."""
    Pair = _class(base, x=int, note=str)

    @hg.graph
    def application(a: hg.TS[int], b: hg.TS[int]):
        note = hg.const("n")
        hg.compare(hg.TSB[Pair].from_ts(x=a, note=note), hg.TSB[Pair].from_ts(x=b, note=note), recordable_id="pair")

    eval_node(application, [1, 2], [1, 2])
    with pytest.raises(Exception, match="record/replay comparison failed"):
        eval_node(application, [1, 2], [1, 3])


def test_equal_plain_dataclass_values_do_not_end_the_order_of_a_tuple():
    """They have no order, but two equal ones are not unordered."""
    Plain = _class(None, n=int)

    @hg.compute_node
    def items(ts: hg.TS[int]) -> hg.TS[tuple[Plain, ...]]:
        return tuple(Plain(n) for n in range(ts.value))

    @hg.graph
    def application(a: hg.TS[int], b: hg.TS[int]) -> hg.TS[tuple[Plain, ...]]:
        return hg.min_(items(a), items(b))

    assert eval_node(application, [2], [1]) == [(Plain(0),)]


@pytest.mark.parametrize("hold", [
    pytest.param(lambda row: {"a": row}, id="dict-value"),
    pytest.param(lambda row: {row: 1}, id="dict-key"),
    pytest.param(lambda row: frozenset({row}), id="frozenset"),
])
def test_a_container_keeps_the_subclass_in_a_tuple_field(hold):
    family = _Family()
    Row = _class(row=tuple[family.Rate, ...])
    value = hold(Row((family.NamedRate(3, "x"),)))
    assert _received(value) == [value]
