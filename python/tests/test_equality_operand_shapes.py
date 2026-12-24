"""``eq_`` and ``ne_`` over every operand shape (hgraph#2553).

Each shape is wired in every combination of the ports that can supply it: a
node output, ``from_ts``, a ``REF``, an unnamed bundle, a bundle whose fields
are in another order, ``TS[int]`` for ``TS[Optional[int]]``. A result is one
character per cycle: ``T``, ``F`` or ``-`` for no tick.

``COMPLETE`` holds the results of release 0.9.39, whose wheel produced them,
except that 0.9.39 swapped the values of a bundle with reordered fields inside
a bundle behind a ``REF`` (hgraph#2556).
``MISSING`` lists the shapes that lack a member: hgraph#2473 changed some of
them on purpose, and each such row keeps the 0.9.39 result beside the new one.
``ne_`` is the negation of ``eq_`` everywhere; 0.9.39 had no ``ne_`` over
bundles.
"""

import itertools
from typing import NamedTuple, Optional

import pytest

from hgraph import (
    JSON,
    REF,
    REMOVE,
    TS,
    TSB,
    TSD,
    TSL,
    TSS,
    TSW,
    TimeSeriesReference,
    Size,
    TimeSeriesSchema,
    WindowSize,
    WiringError,
    component,
    compute_node,
    const,
    eq_,
    graph,
    map_,
    ne_,
    passive,
    to_window,
    ts_schema,
)
from hgraph.test import eval_node


class Inner(TimeSeriesSchema):
    a: TS[int]
    b: TS[int]


class Deep(TimeSeriesSchema):
    x: TSB[Inner]
    b: TS[int]


Window = TSW[int, WindowSize[2], WindowSize[1]]


class WithWindow(TimeSeriesSchema):
    b: TS[int]
    w: Window


Named = TSB[Inner]
Unnamed = TSB[ts_schema(a=TS[int], b=TS[int])]
Reordered = TSB[ts_schema(b=TS[int], a=TS[int])]


def node(tp, make):
    @compute_node
    def source(a: TS[int], b: TS[int]) -> tp:
        return make(a.value, b.value)

    return source


def ref(tp, port):
    @compute_node
    def through_ref(ts: REF[tp]) -> REF[tp]:
        return ts.value

    return lambda a, b: through_ref(port(a, b))


def fields(a, b):
    return {"a": a, "b": b}


def value(a, b):
    return b


named, unnamed, reordered = (node(tp, fields) for tp in (Named, Unnamed, Reordered))
optional = node(TS[Optional[int]], value)
int_dict = node(TSD[int, TS[int]], lambda a, b: {a: b})
int_list = node(TSL[TS[int], Size[2]], lambda a, b: {0: a, 1: b})
named_list = node(TSL[Named, Size[1]], lambda a, b: {0: fields(a, b)})
unnamed_list = node(TSL[Unnamed, Size[1]], lambda a, b: {0: fields(a, b)})


class Shape(NamedTuple):
    type_: object
    #: Ports of the shape, by name, as functions of the inputs ``a`` and ``b``.
    #: ``from_ts`` in a name: assembled in place, so ``passive()`` around it
    #: does not make its members passive.
    ports: dict


SHAPES = {
    "int": Shape(TS[int], {"port": value, "ref": ref(TS[int], value)}),
    "float": Shape(TS[float], {"port": node(TS[float], lambda a, b: b / 3)}),
    "str": Shape(TS[str], {"port": node(TS[str], lambda a, b: str(b))}),
    "tuple": Shape(TS[tuple[int, ...]], {"port": node(TS[tuple[int, ...]], lambda a, b: (a, b))}),
    "json": Shape(TS[JSON], {"port": node(TS[JSON], lambda a, b: JSON(fields(a, b)))}),
    "optional": Shape(
        TS[Optional[int]],
        {"optional": optional, "int": value, "ref_int": ref(TS[int], value)},
    ),
    "set": Shape(TSS[int], {"port": node(TSS[int], lambda a, b: frozenset({b}))}),
    "dict": Shape(TSD[int, TS[int]], {"port": int_dict, "ref": ref(TSD[int, TS[int]], int_dict)}),
    "dict_of_bundles": Shape(
        TSD[int, Named],
        {
            "named": node(TSD[int, Named], lambda a, b: {a: fields(a, b)}),
            "unnamed": node(TSD[int, Unnamed], lambda a, b: {a: fields(a, b)}),
        },
    ),
    "bundle": Shape(
        Named,
        {
            "named": named,
            "unnamed": unnamed,
            "reordered": reordered,
            "from_ts": lambda a, b: Named.from_ts(a=a, b=b),
            "unnamed_from_ts": lambda a, b: Unnamed.from_ts(a=a, b=b),
            "reordered_from_ts": lambda a, b: Reordered.from_ts(a=a, b=b),
            "ref": ref(Named, named),
            "ref_unnamed": ref(Unnamed, unnamed),
            "ref_reordered": ref(Reordered, reordered),
        },
    ),
    "nested": Shape(
        TSB[Deep],
        {
            "from_ts": lambda a, b: TSB[Deep].from_ts(x=named(a, b), b=b),
            "unnamed_from_ts": lambda a, b: TSB[Deep].from_ts(x=unnamed(a, b), b=b),
            "reordered_from_ts": lambda a, b: TSB[Deep].from_ts(x=reordered(a, b), b=b),
            "ref": ref(TSB[Deep], lambda a, b: TSB[Deep].from_ts(x=unnamed(a, b), b=b)),
            "ref_reordered": ref(TSB[Deep], lambda a, b: TSB[Deep].from_ts(x=reordered(a, b), b=b)),
        },
    ),
    "list": Shape(
        TSL[TS[int], Size[2]],
        {
            "port": int_list,
            "from_ts": lambda a, b: TSL.from_ts(a, b),
            "ref": ref(TSL[TS[int], Size[2]], int_list),
        },
    ),
    "list_of_bundles": Shape(
        TSL[Named, Size[1]],
        {
            "named": named_list,
            "unnamed": unnamed_list,
            "from_ts": lambda a, b: TSL.from_ts(named(a, b)),
            "unnamed_from_ts": lambda a, b: TSL.from_ts(unnamed(a, b)),
            "reordered_from_ts": lambda a, b: TSL.from_ts(reordered(a, b)),
            "ref_unnamed": ref(TSL[Unnamed, Size[1]], unnamed_list),
        },
    ),
    "window": Shape(Window, {"port": lambda a, b: to_window(b, 2, 1)}),
    "list_of_windows": Shape(TSL[Window, Size[1]], {"from_ts": lambda a, b: TSL.from_ts(to_window(b, 2, 1))}),
    "bundle_with_window": Shape(
        TSB[WithWindow], {"from_ts": lambda a, b: TSB[WithWindow].from_ts(b=b, w=to_window(b, 2, 1))}
    ),
}
DICTIONARIES = {"dict", "dict_of_bundles"}

OUTER = {
    kind: TSB[type(f"Outer_{kind}", (TimeSeriesSchema,), {"__annotations__": {"f": shape.type_, "y": TS[int]}})]
    for kind, shape in SHAPES.items()
}


# ``left``/``right`` are the two ports of one shape; ``o`` is the bundle that
# declares it as field ``f``, beside the field ``y``.
FORMS = {
    "field": lambda o, left, right, y: (o.from_ts(f=left, y=y), o.from_ts(f=right, y=y)),
    "field, passive left": lambda o, left, right, y: (
        o.from_ts(f=passive(left), y=y),
        o.from_ts(f=right, y=y),
    ),
    "field, passive right": lambda o, left, right, y: (
        o.from_ts(f=left, y=y),
        o.from_ts(f=passive(right), y=y),
    ),
    "field, passive both": lambda o, left, right, y: (
        o.from_ts(f=passive(left), y=y),
        o.from_ts(f=passive(right), y=y),
    ),
    "field, other field passive": lambda o, left, right, y: (
        o.from_ts(f=left, y=passive(y)),
        o.from_ts(f=right, y=passive(y)),
    ),
    "field, left behind REF": lambda o, left, right, y: (
        ref(o, lambda a, b: o.from_ts(f=left, y=y))(None, None),
        o.from_ts(f=right, y=y),
    ),
    "field, both behind REF": lambda o, left, right, y: (
        ref(o, lambda a, b: o.from_ts(f=left, y=y))(None, None),
        ref(o, lambda a, b: o.from_ts(f=right, y=y))(None, None),
    ),
    "operand": lambda o, left, right, y: (left, right),
    "operand, passive left": lambda o, left, right, y: (passive(left), right),
    "list": lambda o, left, right, y: (TSL.from_ts(left), TSL.from_ts(right)),
}

#: Every member has a value from the first cycle. The left value is b, the
#: right value c. ``y`` is the same on both sides.
COMPLETE_INPUTS = {
    "a": [1, None, None, None, None, None, None],
    "b": [2, 3, None, None, None, 4, 5],
    "c": [2, None, 3, None, 4, None, 5],
    "y": [1, None, None, 2, None, None, None],
}
#: Release 0.9.39, by (left is passive, right is passive).
COMPLETE_FIELD = {
    (False, False): "TFTTFTT",
    (True, False): "T-TTF-T",
    (False, True): "TF-T-TT",
    (True, True): "T--T---",
}
#: Release 0.9.39, by (both ports have one type, left is passive). Bundles of
#: two types are never equal as operands; as a field they have the declared type.
COMPLETE_OPERAND = {
    (True, False): "TFT-FTT",
    (True, True): "T-T-F-T",
    (False, False): "FFF-FFF",
    (False, True): "F-F-F-F",
}


def bundle_type(kind, port):
    """The bundle type a port has of its own, where the ports of a shape differ."""
    if kind in ("bundle", "list_of_bundles"):
        return next((name for name in ("unnamed", "reordered") if name in port), "named")
    return None


def complete_result(form, kind, left, right):
    """The 0.9.39 result, or None for a combination that 0.9.39 did not accept."""
    passive_left = form.endswith(("passive left", "passive both")) and "from_ts" not in left
    passive_right = form.endswith(("passive right", "passive both")) and "from_ts" not in right
    if form == "field, other field passive":
        return "TFT-FTT"
    if form.startswith("field"):
        return COMPLETE_FIELD[passive_left, passive_right]
    if kind in ("window", "list_of_windows") or (kind == "optional" and (left == "optional") != (right == "optional")):
        return None
    # A list of bundles is mapped element by element, which ignores passive().
    passive_left = passive_left and kind != "list_of_bundles"
    return COMPLETE_OPERAND[bundle_type(kind, left) == bundle_type(kind, right), passive_left]


def negated(results):
    return results.translate(str.maketrans("TF", "FT"))


def run(op, form, kind, left, right, inputs):
    ports = SHAPES[kind].ports

    @graph
    def g(a: TS[int], b: TS[int], c: TS[int], y: TS[int]) -> TS[bool]:
        return op(*FORMS[form](OUTER[kind], ports[left](a, b), ports[right](a, c), y))

    results = eval_node(g, *(inputs[name] for name in "abcy")) or []
    return "".join("-" if value is None else "FT"[value] for value in results)


def has_operator(op, form, kind):
    """``ne_`` has no overload for two sets or two dictionaries, in 0.9.39 either."""
    return op is eq_ or not (form.startswith("operand") and kind in {"set", *DICTIONARIES})


def complete_results(form, kind):
    """The 0.9.39 results by pair of ports, without the pairs that have none to compare with."""
    pairs = itertools.product(SHAPES[kind].ports, repeat=2)
    results = {pair: complete_result(form, kind, *pair) for pair in pairs}
    return {pair: result for pair, result in results.items() if result is not None}


#: Only what can be compared is a case, so that no case is skipped.
COMPLETE = [
    pytest.param(form, kind, op, results, id=f"{form}-{kind}-{op_name}")
    for form, kind in itertools.product(FORMS, SHAPES)
    if (results := complete_results(form, kind))
    for op_name, op in (("eq_", eq_), ("ne_", ne_))
    if has_operator(op, form, kind)
]


@pytest.mark.parametrize(["form", "kind", "op", "results"], COMPLETE)
def test_complete_operands(form, kind, op, results):
    expected = {pair: negated(result) if op is ne_ else result for pair, result in results.items()}
    assert {pair: run(op, form, kind, *pair, COMPLETE_INPUTS) for pair in results} == expected


LEFT_LACKS_MEMBER = {"a": [1, None, None], "b": [None, 2, None], "c": [2, None, None], "y": [1, None, 2]}
BOTH_LACK_MEMBER = {"a": [1, None, None], "b": [None, 2, None], "c": [None, 2, None], "y": [1, None, None]}
BOTH_LACK_Y = {"a": [1, None, None], "b": [2, None, 3], "c": [2, None, 3], "y": [None, 1, None]}

WHOLE = {"window", "list_of_windows"}
BY_MEMBER = SHAPES.keys() - WHOLE - DICTIONARIES


class Missing(NamedTuple):
    form: str
    kinds: set
    inputs: dict
    release_0_9_39: str
    expected: str
    #: hgraph#2473 changed the result on purpose.
    changed_by_2473: bool
    port: Optional[str] = None


#: An element without a value, on one side or on both, is a difference once
#: another pair has both sides. A dictionary that never ticked is an empty one.
#: Bundles with a window among their fields compare whole, as in 0.9.39.
MISSING = [
    Missing("field", set(SHAPES), LEFT_LACKS_MEMBER, "FTT", "FTT", False),
    Missing("field", BY_MEMBER, BOTH_LACK_MEMBER, "TT-", "FT-", True),
    Missing("field", WHOLE | DICTIONARIES, BOTH_LACK_MEMBER, "TT-", "TT-", False),
    Missing("field", SHAPES.keys() - WHOLE, BOTH_LACK_Y, "TTT", "FTT", True),
    Missing("field", WHOLE, BOTH_LACK_Y, "TTT", "TTT", False),
    Missing("operand", {"bundle"}, LEFT_LACKS_MEMBER, "FT-", "FT-", False, "from_ts"),
    Missing("operand", {"bundle"}, BOTH_LACK_MEMBER, "TT-", "FT-", True, "from_ts"),
    Missing("operand", {"list"}, LEFT_LACKS_MEMBER, "TT-", "FT-", True, "from_ts"),
    Missing("operand", {"list"}, BOTH_LACK_MEMBER, "TT-", "FT-", True, "from_ts"),
    Missing("list", {"int", "bundle", "list"}, BOTH_LACK_MEMBER, "TT-", "-T-", True, "ref"),
    Missing("list", DICTIONARIES, BOTH_LACK_MEMBER, "TT-", "TT-", False),
]


@pytest.mark.parametrize("op", [eq_, ne_], ids=["eq_", "ne_"])
@pytest.mark.parametrize(
    ["row", "kind"],
    [
        pytest.param(row, kind, id=f"{index}-{row.form}-{kind}{'-changed-by-2473' if row.changed_by_2473 else ''}")
        for index, row in enumerate(MISSING)
        for kind in sorted(row.kinds)
    ],
)
def test_missing_members(row, kind, op):
    assert row.changed_by_2473 == (row.release_0_9_39 != row.expected)
    expected = negated(row.expected) if op is ne_ else row.expected
    ports = [row.port] if row.port else SHAPES[kind].ports
    pairs = list(itertools.product(ports, repeat=2))
    assert {pair: run(op, row.form, kind, *pair, row.inputs) for pair in pairs} == dict.fromkeys(pairs, expected)


IntList = TSL[TS[int], Size[2]]
EmptyList = TSL[TS[int], Size[0]]


class WithEmptyList(TimeSeriesSchema):
    x: EmptyList
    b: TS[int]


class DictionaryRow(NamedTuple):
    """``eq_`` over two ``TSD[int, element]``. ``expected`` is the result of
    0.5.41 too, except for ``other_key``; before hgraph#2489 a gap on both sides compared equal.
    The ``empty_list`` rows were not run on 0.5.41."""

    element: object
    left: list
    right: list
    expected: list


def on_both(element, *ticks):
    return DictionaryRow(element, list(ticks), list(ticks), [False, True])


DICTIONARY_ROWS = {
    # The second cycle ticks the missing element on both sides.
    "list": on_both(IntList, {7: {0: 1}}, {7: {1: 2}}),
    "bundle": on_both(Named, {7: {"a": 1}}, {7: {"b": 2}}),
    "bundle_in_bundle": on_both(TSB[Deep], {7: {"x": {"a": 1}, "b": 1}}, {7: {"x": {"b": 2}}}),
    "list_in_list": on_both(TSL[IntList, Size[2]], {7: {0: {0: 1, 1: 1}, 1: {0: 1}}}, {7: {1: {1: 2}}}),
    "list_in_dictionary": on_both(TSD[int, IntList], {7: {1: {0: 1}}}, {7: {1: {1: 2}}}),
    "one_key_of_two": on_both(IntList, {7: {0: 1, 1: 2}, 8: {0: 1}}, {8: {1: 2}}),
    # The gap is on one side only.
    "list_left": DictionaryRow(IntList, [{7: {0: 1}}, {7: {1: 2}}], [{7: {0: 1, 1: 2}}, None], [False, True]),
    "bundle_right": DictionaryRow(Named, [{7: {"a": 1, "b": 2}}, None], [{7: {"a": 1}}, {7: {"b": 2}}], [False, True]),
    # [1, -] and [-, 2]: nothing to compare under the key, which is a difference.
    "list_apart": DictionaryRow(IntList, [{7: {0: 1}}, {7: {1: 2}}], [{7: {1: 2}}, {7: {0: 1}}], [False, True]),
    # A dictionary that never ticked is an empty one, under a key as well.
    "bundle_with_dictionary": DictionaryRow(
        TSB[ts_schema(d=TSD[int, TS[int]], b=TS[int])],
        [{7: {"b": 1}}, {7: {"d": {1: 1}}}],
        [{7: {"b": 1}}, None],
        [True, False],
    ),
    # Two empty dictionaries under different keys: 0.5.41 calls these equal.
    "other_key": DictionaryRow(TSD[int, TS[int]], [{7: {}}, {8: {}}], [{8: {}}, {7: {}}], [False, True]),
    # Floats compare within the tolerance of eq_, as they do in a list or bundle.
    "float": DictionaryRow(TS[float], [{7: 1.0}, {7: 2.0}], [{7: 1.0 + 1e-12}, None], [True, False]),
    "float_in_list": DictionaryRow(
        TSL[TS[float], Size[2]], [{7: {0: 1.0, 1: 1.0}}, {7: {1: 2.0}}], [{7: {0: 1.0, 1: 1.0 + 1e-12}}, None], [True, False]
    ),
    # Two published zero-length lists are equal (hgraph#2600); the second cycle adds a key on one side.
    "empty_list": DictionaryRow(EmptyList, [{7: ()}, {8: ()}], [{7: ()}, None], [True, False]),
    "empty_list_in_list": DictionaryRow(
        TSL[EmptyList, Size[2]], [{7: {0: (), 1: ()}}, {8: {0: (), 1: ()}}], [{7: {0: (), 1: ()}}, None], [True, False]
    ),
    "empty_list_in_bundle": DictionaryRow(
        TSB[WithEmptyList], [{7: {"x": (), "b": 1}}, {7: {"b": 2}}], [{7: {"x": (), "b": 1}}, None], [True, False]
    ),
    "empty_list_in_dictionary": DictionaryRow(
        TSD[int, EmptyList], [{7: {1: ()}}, {7: {2: ()}}], [{7: {1: ()}}, None], [True, False]
    ),
    # Published on one side only: still a difference.
    "empty_list_left": DictionaryRow(
        TSB[WithEmptyList], [{7: {"x": (), "b": 1}}, None], [{7: {"b": 1}}, {7: {"x": ()}}], [False, True]
    ),
}


@pytest.mark.parametrize("as_field", [False, True], ids=["operand", "field"])
@pytest.mark.parametrize("behind_ref", [False, True], ids=["port", "ref"])
@pytest.mark.parametrize("row", DICTIONARY_ROWS.values(), ids=DICTIONARY_ROWS)
def test_elements_under_a_key_compare_as_elsewhere(row, behind_ref, as_field):
    dictionary = TSD[int, row.element]
    outer = TSB[ts_schema(d=dictionary)]

    @compute_node
    def through_ref(ts: REF[dictionary]) -> REF[dictionary]:
        return ts.value

    @graph
    def g(lhs: dictionary, rhs: dictionary) -> TS[bool]:
        if behind_ref:
            lhs = through_ref(lhs)
        return eq_(outer.from_ts(d=lhs), outer.from_ts(d=rhs)) if as_field else eq_(lhs, rhs)

    assert eval_node(g, row.left, row.right) == row.expected


def test_windows_under_a_key_compare_whole():
    """0.5.41 cannot compare them; as elsewhere, the whole value decides."""

    @graph
    def g(lhs: TSD[int, TS[int]], rhs: TSD[int, TS[int]]) -> TS[bool]:
        return eq_(map_(lambda ts: to_window(ts, 2, 1), lhs), map_(lambda ts: to_window(ts, 2, 1), rhs))

    assert eval_node(g, [{7: 1}, {7: 2}], [{7: 1}, {7: 3}]) == [True, False]


def test_every_member_passive_on_both_sides_is_refused():
    @graph
    def g(a: TS[int], b: TS[int]) -> TS[bool]:
        return eq_(Named.from_ts(a=passive(a), b=passive(b)), Named.from_ts(a=passive(a), b=passive(b)))

    with pytest.raises(WiringError, match="passive would deactivate every input"):
        eval_node(g, [1], [1])


def test_a_field_bundle_of_other_fields_is_refused():
    outer = OUTER["bundle"]

    @graph
    def g(a: TS[int], b: TS[int]) -> TS[bool]:
        partial = TSB[ts_schema(a=TS[int])].from_ts(a=a)
        return eq_(outer.from_ts(f=partial, y=a), outer.from_ts(f=named(a, b), y=a))

    with pytest.raises(WiringError, match="does not match the input schema"):
        eval_node(g, [1], [1])


def test_a_member_that_loses_its_value_is_a_difference():
    @compute_node
    def forward(ts: REF[TS[int]], keep: TS[bool]) -> REF[TS[int]]:
        return ts.value if keep.value else TimeSeriesReference.make()

    @graph
    def g(a: TS[int], b: TS[int], keep: TS[bool]) -> TS[bool]:
        return eq_(Named.from_ts(a=a, b=forward(b, keep)), Named.from_ts(a=a, b=b))

    assert eval_node(g, [1, None, 1], [2, None, None], [True, False, None])[-1] is False


class WithDictionary(TimeSeriesSchema):
    d: TSD[int, TS[int]]
    b: TS[int]


class WithList(TimeSeriesSchema):
    x: TSL[TS[int], Size[2]]
    b: TS[int]


ELEMENTS = {
    "bundle": (Named, {"a": 1, "b": 2}),
    "nested": (TSB[Deep], {"x": {"a": 1, "b": 2}, "b": 3}),
    "with_dictionary": (TSB[WithDictionary], {"d": {1: 1}, "b": 2}),
    "with_list": (TSB[WithList], {"x": {0: 1, 1: 2}, "b": 3}),
    "with_empty_list": (TSB[WithEmptyList], {"x": (), "b": 3}),
}


@pytest.mark.parametrize(["op", "equal"], [(eq_, True), (ne_, False)], ids=["eq_", "ne_"])
@pytest.mark.parametrize("kind", ["bundle", "nested", "with_dictionary", "with_list"])
@pytest.mark.parametrize("swapped", [False, True], ids=["left_only", "right_only"])
def test_a_mapped_key_on_one_side_has_no_result(kind, op, equal, swapped):
    """The operand without the key is unbound (hgraph#2561). As in 0.9.39 the
    key has no result until both sides have it, and keeps its last one when a
    side drops it."""
    element, value = ELEMENTS[kind]

    @graph
    def g(lhs: TSD[str, element], rhs: TSD[str, element]) -> TSD[str, TS[bool]]:
        return map_(lambda l, r: op(l, r), lhs, rhs)

    both = [{"p": value, "q": value}, None, None, None]
    late = [{"p": value}, {"q": value}, {"q": REMOVE}, {"q": value}]
    operands = (late, both) if swapped else (both, late)
    assert eval_node(g, *operands) == [{"p": equal}, {"q": equal}, None, {"q": equal}]


@pytest.mark.parametrize(["op", "equal"], [(eq_, True), (ne_, False)], ids=["eq_", "ne_"])
@pytest.mark.parametrize("kind", ["bundle", "nested", "with_dictionary", "with_list", "dictionary", "list"])
def test_an_unbound_field_is_a_difference(kind, op, equal):
    """An unbound field has no value, so it differs once another field compares."""
    extra = {"dictionary": (TSD[int, TS[int]], {1: 1}), "list": (TSL[TS[int], Size[2]], {0: 1, 1: 2})}
    element, value = {**ELEMENTS, **extra}[kind]
    outer = TSB[type(f"Unbound_{kind}", (TimeSeriesSchema,), {"__annotations__": {"f": element, "y": TS[int]}})]

    @graph
    def g(lhs: TSD[str, element], rhs: TSD[str, element], y: TS[int]) -> TSD[str, TS[bool]]:
        return map_(lambda l, r, y: op(outer.from_ts(f=l, y=y), outer.from_ts(f=r, y=y)), lhs, rhs, y)

    results = eval_node(g, [{"p": value}, None], [None, {"p": value}], [1, None])
    assert results == [{"p": not equal}, {"p": equal}]


#: Each kind with a dictionary somewhere, which compares as an empty one when it never ticked.
OPERANDS = {
    **ELEMENTS,
    "only_dictionary": (TSB[ts_schema(d=TSD[int, TS[int]])], {"d": {1: 1}}),
    "nested_dictionary": (
        TSB[ts_schema(x=TSB[WithDictionary], b=TS[int])],
        {"x": {"d": {1: 1}, "b": 2}, "b": 3},
    ),
    "list_of_dictionaries": (
        TSB[ts_schema(x=TSL[TSD[int, TS[int]], Size[2]], b=TS[int])],
        {"x": {0: {1: 1}, 1: {1: 1}}, "b": 3},
    ),
}


@pytest.mark.parametrize(["op", "equal"], [(eq_, True), (ne_, False)], ids=["eq_", "ne_"])
@pytest.mark.parametrize("kind", OPERANDS)
@pytest.mark.parametrize("empty", ["left", "right", "both"])
def test_an_operand_behind_an_empty_reference_has_no_result(kind, op, equal, empty):
    """hgraph#2565, as in 0.9.39: no result while a reference is empty, also
    when it becomes empty again and the other operand ticks."""
    bundle, value = OPERANDS[kind]

    @compute_node(valid=("keep",))
    def forward(ts: REF[bundle], keep: TS[bool]) -> REF[bundle]:
        return ts.value if keep.value else TimeSeriesReference.make()

    @graph
    def g(lhs: bundle, rhs: bundle, keep: TS[bool]) -> TS[bool]:
        return op(
            lhs if empty == "right" else forward(lhs, keep),
            rhs if empty == "left" else forward(rhs, keep),
        )

    ticks = [value, None, None, value, None]
    assert eval_node(g, ticks, ticks, [False, True, False, None, True]) == [None, equal, None, None, equal]


@pytest.mark.parametrize(["op", "equal"], [(eq_, True), (ne_, False)], ids=["eq_", "ne_"])
@pytest.mark.parametrize("kind", OPERANDS)
def test_an_operand_that_never_ticked_has_no_result(kind, op, equal):
    """As in 0.9.39: no result until both operands have a value (hgraph#2565)."""
    bundle, value = OPERANDS[kind]

    @graph
    def g(lhs: bundle, rhs: bundle) -> TS[bool]:
        return op(lhs, rhs)

    assert not eval_node(g, [None, None], [None, None])
    assert not eval_node(g, [value, value], [None, None])
    assert not eval_node(g, [None, None], [value, value])
    assert eval_node(g, [None, value], [value, None]) == [None, equal]
    assert eval_node(g, [value, None], [None, value]) == [None, equal]


@compute_node
def _named(a: TS[int]) -> Named:
    return {"a": a.value, "b": 2}


@compute_node
def _unnamed(a: TS[int]) -> Unnamed:
    return {"a": a.value, "b": 2}


@compute_node
def _reordered(a: TS[int]) -> Reordered:
    return {"b": 2, "a": a.value}


@pytest.mark.parametrize("lhs, rhs", list(itertools.product([_named, _unnamed, _reordered], repeat=2)))
def test_list_elements_compare_as_the_declared_bundle(lhs, rhs):
    """The list names the bundle, whatever node supplies the element (hgraph#2549)."""
    declared = TSL[Named, Size[1]]

    def compare(operator):
        @graph
        def g(a: TS[int], b: TS[int]) -> TS[bool]:
            return operator(declared.from_ts(lhs(a)), declared.from_ts(rhs(b)))

        return eval_node(g, [2, 2, 3], [2, 3, 3])

    assert compare(eq_) == [True, False, True]
    assert compare(ne_) == [False, True, False]


@pytest.mark.parametrize("op, equal", [(eq_, True), (ne_, False)], ids=["eq_", "ne_"])
@pytest.mark.parametrize("swapped", [False, True], ids=["reordered_right", "reordered_left"])
def test_list_elements_with_a_window_compare_whole(op, equal, swapped):
    """The fields pair by name, and one missing on both sides is equal, as for
    two bundles of the declared type (hgraph#2634)."""
    declared, other = TSB[WithWindow], TSB[ts_schema(w=Window, b=TS[int])]

    @compute_node
    def through_ref(ts: REF[other]) -> REF[other]:
        return ts.value

    @graph
    def g(a: TS[int], b: TS[int], a_field: TS[int], b_field: TS[int]) -> TS[bool]:
        sides = [
            declared.from_ts(b=a_field, w=to_window(a, 2, 1)),
            through_ref(other.from_ts(w=to_window(b, 2, 1), b=b_field)),
        ]
        lists = [TSL[declared, Size[1]].from_ts(side) for side in sides]
        return op(*(reversed(lists) if swapped else lists))

    results = eval_node(g, [1, None, 2, None], [1, None, 3, None], [None, 5, None, None], [None, None, None, 5])
    assert results[:3] == [equal, not equal, not equal]
    results = eval_node(g, [1, 2, None], [1, 2, None], [None, None, 5], [None, None, 5])
    assert results == [equal, equal, equal]


def test_list_elements_of_nested_bundles_compare_by_name():
    """At every depth: the fields of a bundle in a bundle can be in another order too."""
    other = TSB[ts_schema(b=TS[int], x=Reordered)]

    @compute_node
    def deep(a: TS[int]) -> TSB[Deep]:
        return {"x": {"a": a.value, "b": 2}, "b": 3}

    @compute_node
    def reordered_deep(a: TS[int]) -> other:
        return {"b": 3, "x": {"b": 2, "a": a.value}}

    declared = TSL[TSB[Deep], Size[2]]

    @graph
    def g(a: TS[int], b: TS[int]) -> TS[bool]:
        return eq_(declared.from_ts(deep(a), deep(a)), declared.from_ts(reordered_deep(b), deep(a)))

    assert eval_node(g, [2, 3, None], [2, None, 3]) == [True, False, True]


class Parity(TimeSeriesSchema):
    parity_of: TS[int]


class Listed(TimeSeriesSchema):
    listed_parity_of: TS[int]


ParityList = TSL[TSB[Listed], Size[1]]


@compute_node(overloads=eq_)
def eq_parity(lhs: TSB[Parity], rhs: TSB[Parity]) -> TS[bool]:
    return lhs.parity_of.value % 2 == rhs.parity_of.value % 2


@compute_node(overloads=eq_)
def eq_parity_list(lhs: ParityList, rhs: ParityList) -> TS[bool]:
    return lhs[0].listed_parity_of.value % 2 == rhs[0].listed_parity_of.value % 2


@compute_node
def _parity(a: TS[int]) -> TSB[Parity]:
    return {"parity_of": a.value}


@compute_node
def _unnamed_parity(a: TS[int]) -> TSB[ts_schema(parity_of=TS[int])]:
    return {"parity_of": a.value}


@compute_node
def _parity_list(a: TS[int]) -> ParityList:
    return {0: {"listed_parity_of": a.value}}


@compute_node
def _unnamed_parity_list(a: TS[int]) -> TSL[TSB[ts_schema(listed_parity_of=TS[int])], Size[1]]:
    return {0: {"listed_parity_of": a.value}}


@pytest.mark.parametrize("op, equal", [(eq_, True), (ne_, False)], ids=["eq_", "ne_"])
@pytest.mark.parametrize("declared, named, unnamed", [
    (TSB[Parity], _parity, _unnamed_parity),
    (ParityList, _parity_list, _unnamed_parity_list),
], ids=["bundle", "list"])
def test_an_overload_compares_list_elements_of_another_type(op, equal, declared, named, unnamed):
    """An application's own ``eq_`` over a bundle, or over a list, also takes
    the elements that a list declares as that type (hgraph#2634)."""

    @graph
    def g(a: TS[int], b: TS[int], swapped: bool) -> TS[bool]:
        lists = [TSL[declared, Size[1]].from_ts(named(a)), TSL[declared, Size[1]].from_ts(unnamed(b))]
        return op(*(reversed(lists) if swapped else lists))

    for swapped in (False, True):
        assert eval_node(g, [2, 3, 5], [4, None, 7], swapped) == [equal, not equal, equal]


class WithComponent(TimeSeriesSchema):
    component_parity_of: TS[int]


@component
def _parity_of(ts: TS[int]) -> TS[int]:
    return ts % const(2)


@graph(overloads=eq_)
def eq_parity_component(lhs: TSB[WithComponent], rhs: TSB[WithComponent]) -> TS[bool]:
    return _parity_of(lhs.component_parity_of) == rhs.component_parity_of % const(2)


@compute_node
def _with_component(a: TS[int]) -> TSB[WithComponent]:
    return {"component_parity_of": a.value}


@compute_node
def _unnamed_with_component(a: TS[int]) -> TSB[ts_schema(component_parity_of=TS[int])]:
    return {"component_parity_of": a.value}


@pytest.mark.parametrize("nested", [False, True])
def test_an_overload_with_a_component_compares_every_element(nested):
    """The element pairs share the component, as the indices of a ``map_`` do."""

    def listed(make, ts):
        elements = TSL[TSB[WithComponent], Size[2]].from_ts(make(ts), make(ts + const(2)))
        return TSL[TSL[TSB[WithComponent], Size[2]], Size[2]].from_ts(elements, elements) if nested else elements

    @graph
    def g(a: TS[int], b: TS[int]) -> TS[bool]:
        return eq_(listed(_with_component, a), listed(_unnamed_with_component, b))

    assert eval_node(g, [2, 3, 5], [4, None, 7]) == [True, False, True]


class FirstName(TimeSeriesSchema):
    a: TS[int]
    b: TS[int]


class SecondName(TimeSeriesSchema):
    a: TS[int]
    b: TS[int]


def _of_bundle(bundle):
    return bundle


def _of_field(bundle):
    return TSB[ts_schema(x=bundle)]


def _of_list(bundle):
    return TSL[bundle, Size[2]]


def _of_dict(bundle):
    return TSD[int, bundle]


@pytest.mark.parametrize("op, equal", [(eq_, True), (ne_, False)], ids=["eq_", "ne_"])
@pytest.mark.parametrize("shape, value", [
    (_of_bundle, lambda bundle: bundle),
    (_of_field, lambda bundle: {"x": bundle}),
    (_of_list, lambda bundle: {0: bundle, 1: bundle}),
    (_of_dict, lambda bundle: {1: bundle}),
], ids=["bundle", "field", "list", "dict"])
def test_list_elements_of_two_names_compare_as_the_declared_unnamed_bundle(op, equal, shape, value):
    """Neither bundle can stand for the other, but the list declares both as one type (hgraph#2634)."""

    @compute_node
    def first(a: TS[int]) -> shape(TSB[FirstName]):
        return value({"a": a.value, "b": 2})

    @compute_node
    def second(a: TS[int]) -> shape(TSB[SecondName]):
        return value({"a": a.value, "b": 2})

    declared = TSL[shape(Unnamed), Size[1]]

    @graph
    def g(a: TS[int], b: TS[int]) -> TS[bool]:
        return op(declared.from_ts(first(a)), declared.from_ts(second(b)))

    assert eval_node(g, [2, 2, 3], [2, 3, 3]) == [equal, not equal, equal]
