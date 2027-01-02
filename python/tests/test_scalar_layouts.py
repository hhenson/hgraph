"""Results do not depend on when a scalar was converted (hgraph#2665).

A class is registered when hgraph first sees it, and each new class can change
the memory layout of the values of others. Equality, lookup and node sharing go
by the class and the values, never by that layout. A class registers once in a
process, so each test makes its own.
"""
import dataclasses
import subprocess
import sys
import typing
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


@pytest.mark.parametrize("extra_first", [False, True], ids=["rate-before-extra", "extra-before-rate"])
def test_a_field_of_any_type_holds_an_unseen_subclass_of_a_class_beside_it(extra_first):
    """An Any field holding an unseen subclass beside a base-typed field keeps
    both values and decides untagged-dict acceptance from classes known when
    conversion starts, in either field order."""
    Rate = _class(n=int)
    Envelope = _class(extra=object, rate=Rate) if extra_first else _class(rate=Rate, extra=object)
    received = []
    late_box = []

    @hg.compute_node
    def receive(ts: hg.TS[int], c: object) -> hg.TS[int]:
        received.append(c)
        return ts.value

    @hg.graph
    def application(ts: hg.TS[int]) -> hg.TS[int]:
        # Register Rate first, then define LateRate DURING wiring (after
        # eval_node's initial _finalize_compound_scalar_types) so LateRate is
        # genuinely unseen when Envelope's conversion starts.
        first = receive(ts, Rate(0))
        LateRate = _class(Rate, extra=int)
        late_box.append(LateRate)
        dict_beside_late = (
            Envelope(LateRate(4, 5), {"n": 3}) if extra_first else Envelope({"n": 3}, LateRate(4, 5))
        )
        second = receive(ts, dict_beside_late)
        both_late = (
            Envelope(LateRate(3, 4), LateRate(1, 2)) if extra_first else Envelope(LateRate(1, 2), LateRate(3, 4))
        )
        third = receive(ts, both_late)
        in_list = (
            [Envelope(LateRate(2, 3), Rate(1)), Envelope("b", LateRate(4, 5))]
            if extra_first
            else [Envelope(Rate(1), LateRate(2, 3)), Envelope(LateRate(4, 5), "b")]
        )
        fourth = receive(ts, in_list)
        return first + second + third + fourth

    assert eval_node(application, [1]) == [4]
    LateRate = late_box[0]
    expected_dict = Envelope(LateRate(4, 5), Rate(3)) if extra_first else Envelope(Rate(3), LateRate(4, 5))
    expected_both = Envelope(LateRate(3, 4), LateRate(1, 2)) if extra_first else Envelope(LateRate(1, 2), LateRate(3, 4))
    expected_list = (
        [Envelope(LateRate(2, 3), Rate(1)), Envelope("b", LateRate(4, 5))]
        if extra_first
        else [Envelope(Rate(1), LateRate(2, 3)), Envelope(LateRate(4, 5), "b")]
    )
    assert received == [Rate(0), expected_dict, expected_both, expected_list]

    # Once LateRate is registered before a conversion starts, an untagged dict
    # for the now-polymorphic Rate field is refused as on main.
    with pytest.raises(Exception, match="discriminator"):
        _received(Envelope(LateRate(4, 5), {"n": 3}) if extra_first else Envelope({"n": 3}, LateRate(4, 5)))


@pytest.mark.parametrize("shape", ["bare", "tuple", "dict", "list", "nested"])
def test_an_attribute_with_a_new_class_at_each_read_succeeds(shape):
    """Single-pass scalar conversion does not loop on a dynamic property that
    synthesises a fresh class on each read; the node receives the value."""
    Holder = _class(extra=object)
    Outer = _class(holder=Holder)
    reads = 0

    class DynamicAttr:
        @property
        def extra(self):
            nonlocal reads
            reads += 1
            cls = _class(n=int)
            return cls(reads)

    if shape in ("bare", "tuple", "dict"):
        scalar_type = (
            Holder if shape == "bare"
            else tuple[Holder, ...] if shape == "tuple"
            else dict[str, Holder]
        )
        payload = (
            DynamicAttr() if shape == "bare"
            else (DynamicAttr(),) if shape == "tuple"
            else {"a": DynamicAttr()}
        )

        @hg.graph
        def typed_app() -> hg.TS[scalar_type]:
            return hg.const(payload, hg.TS[scalar_type])

        (result,) = eval_node(typed_app)
        item = result["a"] if shape == "dict" else result[0] if shape == "tuple" else result
    else:
        payload = [Outer(DynamicAttr())] if shape == "list" else [(Outer(DynamicAttr()),)]
        (result,) = _received(payload)
        outer = result[0] if shape == "list" else result[0][0]
        assert isinstance(outer, Outer)
        item = outer.holder

    assert reads >= 1
    assert isinstance(item, Holder)
    assert item.extra.n >= 1


@pytest.mark.parametrize("make", [
    pytest.param(lambda h, c: (h(c(1, 2)),), id="homogeneous-tuple"),
    pytest.param(lambda h, c: (h(c(1, 2)), 1), id="heterogeneous-tuple"),
    pytest.param(lambda h, c: ((h(c(1, 2)),),), id="nested-tuple"),
])
def test_tuple_scalars_preserve_subclass_in_field(make):
    """hgraph#2660: tuples of CompoundScalar values keep subclass fields."""
    Base = _class(n=int)
    Child = _class(Base, m=int)
    Holder = _class(item=Base)
    value = make(Holder, Child)
    assert _received(value) == [value]


@pytest.mark.parametrize("mode", ["object", "typed", "tuple"])
def test_late_subclass_is_preserved_outside_a_running_graph(mode):
    """Operator Ruling A: a subclass defined after its base was used stays
    intact in detached scalars instead of being sliced to its base."""
    Rate = _class(n=int)
    Holder = _class(rate=Rate)
    assert _received(Holder(Rate(1))) == [Holder(Rate(1))]

    Late = _class(Rate, extra=int)
    expected = (Holder(Late(4, 5)),) if mode == "tuple" else Holder(Late(4, 5))

    if mode == "typed":
        received = []

        @hg.compute_node
        def receive_typed(ts: hg.TS[int], c: Holder) -> hg.TS[int]:
            received.append(c)
            return ts.value

        @hg.graph
        def application(ts: hg.TS[int]) -> hg.TS[int]:
            return receive_typed(ts, expected)

        assert eval_node(application, [1]) == [1]
        assert received == [expected]
    else:
        assert _received(expected) == [expected]


def test_plain_dataclass_in_graph_projects_unseen_rate_subclass_as_base():
    """Edit 3: a plain dataclass in a running graph projects an unseen Rate
    subclass through the graph snapshot's Rate binding without throwing."""
    Rate = _class(n=int)
    Plain = _class(None, rate=Rate)
    late_box = []

    @hg.compute_node
    def produce(ts: hg.TS[int]) -> hg.TS[Plain]:
        if ts.value == 1:
            return Plain(Rate(1))
        if not late_box:
            late_box.append(_class(Rate, extra=int))
        return Plain(late_box[0](4, 5))

    @hg.graph
    def from_node(ts: hg.TS[int]) -> hg.TS[Rate]:
        return produce(ts).rate

    assert eval_node(from_node, [1, 2]) == [Rate(1), Rate(4)]

    # Fresh classes so eval_node's pre-run finalization does not see Late1b
    # before from_node_copied executes.
    Rate1b = _class(n=int)
    Plain1b = _class(None, rate=Rate1b)
    late_box1b = []

    @hg.compute_node
    def produce1b(ts: hg.TS[int]) -> hg.TS[Plain1b]:
        if ts.value == 1:
            return Plain1b(Rate1b(1))
        if not late_box1b:
            late_box1b.append(_class(Rate1b, extra=int))
        return Plain1b(late_box1b[0](4, 5))

    @hg.graph
    def from_node_copied(ts: hg.TS[int]) -> hg.TS[Rate1b]:
        return hg.default(produce1b(ts), hg.const(Plain1b(Rate1b(0)), hg.TS[Plain1b])).rate

    assert eval_node(from_node_copied, [1, 2]) == [Rate1b(1), Rate1b(4)]

    # Copying a detached scalar Plain(Late(...)) into a graph TS[Plain] slot
    # rebinds to the destination slot's realization (where Late2 is known to
    # the graph snapshot via finalization).
    Rate2 = _class(n=int)
    Plain2 = _class(None, rate=Rate2)
    assert _received(Rate2(0)) == [Rate2(0)]
    Late2 = _class(Rate2, extra=int)

    @hg.graph
    def from_const(ts: hg.TS[int]) -> hg.TS[Rate2]:
        return hg.const(Plain2(Late2(4, 5)), hg.TS[Plain2]).rate

    assert eval_node(from_const, [1]) == [Late2(4, 5)]

    # Copying a plain dataclass SUBCLASS into a base-typed graph slot keeps its
    # concrete class (active_schema) while rebinding its field layout.
    Rate3 = _class(n=int)
    Plain3 = _class(None, rate=Rate3)
    SubPlain3 = _class(Plain3, tag=str)
    assert _received(Rate3(0)) == [Rate3(0)]
    Late3 = _class(Rate3, extra=int)

    @hg.graph
    def from_const_sub_value(ts: hg.TS[int]) -> hg.TS[Plain3]:
        return hg.const(SubPlain3(Late3(4, 5), "keep"), hg.TS[Plain3])

    @hg.graph
    def from_const_sub_rate(ts: hg.TS[int]) -> hg.TS[Rate3]:
        return hg.const(SubPlain3(Late3(4, 5), "keep"), hg.TS[Plain3]).rate

    (copied,) = eval_node(from_const_sub_value, [1])
    assert type(copied) is SubPlain3
    assert copied == SubPlain3(Late3(4, 5), "keep")
    assert eval_node(from_const_sub_rate, [1]) == [Late3(4, 5)]

    # Also test a plain dataclass subclass copied through a graph slot when
    # holding a runtime-unseen Rate subclass (not in the graph snapshot).
    Rate4 = _class(n=int)
    Plain4 = _class(None, rate=Rate4)
    SubPlain4 = _class(Plain4, tag=str)
    late_box4 = []

    @hg.compute_node
    def produce_sub(ts: hg.TS[int]) -> hg.TS[Plain4]:
        if ts.value == 1:
            return SubPlain4(Rate4(1), "a")
        if not late_box4:
            late_box4.append(_class(Rate4, extra=int))
        return SubPlain4(late_box4[0](4, 5), "b")

    @hg.graph
    def sub_copied_value(ts: hg.TS[int]) -> hg.TS[Plain4]:
        return hg.default(produce_sub(ts), hg.const(Plain4(Rate4(0)), hg.TS[Plain4]))

    got_sub = eval_node(sub_copied_value, [1, 2])
    assert [type(v) for v in got_sub] == [SubPlain4, SubPlain4]
    assert [v.tag for v in got_sub] == ["a", "b"]

    # Fresh classes so Late5 is genuinely unseen when sub_copied_rate runs.
    Rate5 = _class(n=int)
    Plain5 = _class(None, rate=Rate5)
    SubPlain5 = _class(Plain5, tag=str)
    late_box5 = []

    @hg.compute_node
    def produce_sub5(ts: hg.TS[int]) -> hg.TS[Plain5]:
        if ts.value == 1:
            return SubPlain5(Rate5(1), "a")
        if not late_box5:
            late_box5.append(_class(Rate5, extra=int))
        return SubPlain5(late_box5[0](4, 5), "b")

    @hg.graph
    def sub_copied_rate(ts: hg.TS[int]) -> hg.TS[Rate5]:
        return hg.default(produce_sub5(ts), hg.const(Plain5(Rate5(0)), hg.TS[Plain5])).rate

    assert eval_node(sub_copied_rate, [1, 2]) == [Rate5(1), Rate5(4)]


def test_recursive_compound_scalar_preserves_subclass_without_snapshot():
    """Edit 4: recursive Owned and Shared edges preserve subclasses in detached scalars."""
    ns = f"tests.scalar_layouts.tree_{next(_NUMBER)}"

    @dataclasses.dataclass(frozen=True)
    class Tree(hg.CompoundScalar, namespace=ns):
        n: int = 0
        child: typing.Optional["Tree"] = None

    @dataclasses.dataclass(frozen=True)
    class NamedTree(Tree, namespace=ns):
        name: str = ""

    value = Tree(1, NamedTree(2, None, "x"))
    assert _received(value) == [value]
    assert _received((value,)) == [(value,)]
    assert _received({"t": value}) == [{"t": value}]

    # Shared[T] field preserves subclasses in detached scalars as well.
    Base = _class(n=int)
    Sub = _class(Base, name=str)
    SharedHolder = _class(item=hg.Shared[Base])
    shared_val = SharedHolder(Sub(7, "shared"))
    assert _received(shared_val) == [shared_val]
    assert _received((shared_val,)) == [(shared_val,)]
    assert _received({"s": shared_val}) == [{"s": shared_val}]


def test_json_builder_output_unchanged_for_monomorphic_and_polymorphic_scalars():
    """Architect 2B edit 1: detached open-Bundle layout does not add __type__
    tags to monomorphic CompoundScalar JSON output."""
    Solo = _class(n=int, label=str)
    assert hg.to_json_builder(Solo)(Solo(3, "ok")) == '{"n": 3, "label": "ok"}'

    Base = _class(n=int)
    Sub = _class(Base, m=int)
    Holder = _class(item=Base)
    # Register Sub before serialising so Base is polymorphic.
    assert _received(Sub(1, 2)) == [Sub(1, 2)]

    base_json = hg.to_json_builder(Base)(Base(3))
    sub_json = hg.to_json_builder(Base)(Sub(3, 4))
    holder_json = hg.to_json_builder(Holder)(Holder(Sub(3, 4)))
    assert '"__type__":' in base_json and '"n": 3' in base_json
    assert '"__type__":' in sub_json and '"m": 4' in sub_json
    assert holder_json == f'{{"item": {sub_json}}}'
    assert hg.from_json_builder(Base)(base_json) == Base(3)
    assert hg.from_json_builder(Base)(sub_json) == Sub(3, 4)
    assert hg.from_json_builder(Holder)(holder_json) == Holder(Sub(3, 4))


def test_ts_object_in_running_graph_keeps_graph_snapshot_semantics():
    """Edit 2 / hgraph#2667: inside a running graph, TS[object] keeps the
    active graph snapshot rather than switching to detached open Bundles."""
    FreshBase = _class(n=int)
    FreshChild = _class(FreshBase, extra=int)
    FreshHolder = _class(item=FreshBase)

    @hg.compute_node
    def emit(ts: hg.TS[int]) -> hg.TS[object]:
        return (FreshHolder(FreshChild(ts.value, ts.value + 10)),)

    # FreshBase/FreshChild were not registered before the graph snapshot was
    # captured, matching 0.9.43's running-graph behavior.
    assert eval_node(emit, [1]) == [(FreshHolder(FreshBase(1)),)]


@pytest.mark.parametrize("pooled", [False, True], ids=["inline", "pooled"])
def test_multilevel_const_grandchild_in_inline_and_pooled_graph_storage(pooled):
    """Multi-level OpenBundle(Mid) holding GrandChild copies cleanly into both
    inline and pooled graph UnionEntry(Base) storage."""
    Base = _class(n=int)
    Mid = _class(Base, m=int)
    Grand = _class(Mid, a=int, b=int, c=int, d=int, e=int)
    Holder = _class(item=Base)
    MidHolder = _class(item=Mid)
    # Register all classes before wiring so the graph snapshot includes Grand.
    assert _received(Grand(1, 2, 3, 4, 5, 6, 7)) == [Grand(1, 2, 3, 4, 5, 6, 7)]

    @hg.graph
    def app(ts: hg.TS[int]) -> hg.TS[Holder]:
        return hg.const(Holder(Grand(1, 2, 3, 4, 5, 6, 7)), hg.TS[Holder])

    @hg.graph
    def app_mid(ts: hg.TS[int]) -> hg.TS[MidHolder]:
        return hg.const(MidHolder(Grand(1, 2, 3, 4, 5, 6, 7)), hg.TS[MidHolder])

    with hg.GlobalState():
        if pooled:
            hg.set_pooled_compound_scalar_storage(True)
        assert eval_node(app, [1]) == [Holder(Grand(1, 2, 3, 4, 5, 6, 7))]
        assert eval_node(app_mid, [1]) == [MidHolder(Grand(1, 2, 3, 4, 5, 6, 7))]


def test_single_use_arrow_stream_beside_unseen_class_is_not_drained():
    """Single-pass scalar conversion consumes an Arrow RecordBatchReader once
    even when an unseen CompoundScalar appears beside it in a container."""
    import pyarrow as pa

    table = pa.table({"x": [1, 2, 3]})
    reader = pa.RecordBatchReader.from_batches(table.schema, table.to_batches())
    Unseen = _class(label=str)

    received = _received((reader, Unseen("hi")))
    assert len(received) == 1
    got_frame, got_tag = received[0]
    assert got_tag == Unseen("hi")
    assert pa.table(got_frame).to_pydict() == {"x": [1, 2, 3]}


def test_cyclic_python_object_in_open_box_beside_unseen_class():
    """No pre-crawler walk means a cyclic opaque Python object inside an object
    field does not overflow the stack."""
    OpenBox = _class(item=object)
    Unseen = _class(label=str)

    class Node:
        pass

    cycle = Node()
    cycle.self_ref = cycle
    received = _received([OpenBox(cycle), OpenBox(Unseen("hi"))])
    assert len(received) == 1
    assert received[0][0].item is cycle
    assert received[0][1].item == Unseen("hi")


def test_reset_registries_with_compound_scalar_in_global_state_exits_cleanly():
    """Edit 5: reset_registries with CompoundScalar and Shared[T] values alive
    in GlobalState neither calls std::terminate nor crashes on post-reset use
    or interpreter teardown."""
    code = (
        "import dataclasses, hgraph as hg, _hgraph\n"
        "@dataclasses.dataclass(frozen=True)\n"
        "class Rate(hg.CompoundScalar):\n"
        "    n: int = 0\n"
        "@dataclasses.dataclass(frozen=True)\n"
        "class NamedRate(Rate):\n"
        "    name: str = ''\n"
        "@dataclasses.dataclass(frozen=True)\n"
        "class SharedHolder(hg.CompoundScalar):\n"
        "    item: hg.Shared[Rate] = None\n"
        "state = hg.GlobalState()\n"
        "state['a'] = Rate(3)\n"
        "state['b'] = NamedRate(3, 'x')\n"
        "state['s'] = SharedHolder(NamedRate(7, 's'))\n"
        "_hgraph.reset_registries()\n"
        "assert len(state) == 0\n"
        "# Allocate fresh values after reset to churn heap memory before teardown.\n"
        "fresh = hg.GlobalState()\n"
        "for i in range(64):\n"
        "    fresh[f'k{i}'] = [i, str(i)]\n"
        "state['after'] = 42\n"
        "assert state['after'] == 42\n"
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


def test_homogeneous_none_tuple_refused_like_list_while_heterogeneous_allows_none():
    """Homogeneous tuples reject None elements like List from_python (matching
    0.9.43/main and tuple[object, ...]); heterogeneous tuples keep unset slots."""
    with pytest.raises(Exception, match="List value does not allow None elements"):
        _received((None,))
    with pytest.raises(Exception, match="List value does not allow None elements"):
        _received((None, None))
    assert _received((1, None)) == [(1, None)]


@pytest.mark.parametrize("hold, typed", [
    pytest.param(lambda cfg: {"a": cfg}, False, id="dict-value-object"),
    pytest.param(lambda cfg: {"a": cfg}, True, id="dict-value-typed"),
    pytest.param(lambda cfg: {cfg: 1}, False, id="dict-key"),
    pytest.param(lambda cfg: frozenset({cfg}), False, id="frozenset"),
    pytest.param(lambda cfg: {cfg}, False, id="set"),
])
def test_dict_and_set_scalars_preserve_compound_scalar_fields_with_subclass(hold, typed):
    """hgraph#2653: dicts and sets of CompoundScalar keep real field values
    when the class has a subclass."""
    Cfg = _class(n=int)
    _class(Cfg, m=int)
    value = hold(Cfg(7))
    if typed:
        received = []

        @hg.compute_node
        def receive_typed(ts: hg.TS[int], c: dict[str, Cfg]) -> hg.TS[int]:
            received.append(c)
            return ts.value

        @hg.graph
        def application(ts: hg.TS[int]) -> hg.TS[int]:
            return receive_typed(ts, value)

        assert eval_node(application, [1]) == [1]
        assert received == [value]
    else:
        assert _received(value) == [value]


@pytest.mark.parametrize("make", [
    pytest.param(lambda e, u: (e(1, "a"), e(3, u("hi")), e(5, "b")), id="tuple"),
    pytest.param(lambda e, u: ((e(1, "a"),), (e(3, u("hi")),), (e(5, "b"),)), id="nested"),
    pytest.param(lambda e, u: [e(1, "a"), e(3, u("hi")), e(5, "b")], id="list"),
    pytest.param(lambda e, u: {"a": e(1, "a"), "b": e(3, u("hi")), "c": e(5, "b")}, id="dict-value"),
    pytest.param(lambda e, u: frozenset({e(1, "a"), e(3, u("hi")), e(5, "b")}), id="frozenset"),
    pytest.param(lambda e, u: {e(1, "a"), e(3, u("hi")), e(5, "b")}, id="set"),
    pytest.param(lambda e, u: {u("hi"): e(1, "a"), u("lo"): e(3, "b")}, id="unseen-dict-key"),
    pytest.param(lambda e, u: {e(1, "a"): u("hi"), e(3, "b"): u("lo")}, id="unseen-dict-value"),
])
def test_a_container_holds_an_unseen_class_between_subclass_values(make):
    """Finding 2: a container holding an unseen class between subclass-bearing
    values converts in one layout without crashing or slicing."""
    KeyBase = _class(k=int)
    KeyChild = _class(KeyBase, m=int)
    Envelope = _class(item=KeyBase, extra=object)
    Unseen = _class(label=str)
    value = make(lambda k, extra: Envelope(KeyChild(k, k + 1), extra), Unseen)
    assert _received(value) == [value]
