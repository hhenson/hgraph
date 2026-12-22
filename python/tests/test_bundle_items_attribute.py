"""A ``CompoundScalar`` may name a field or a method ``items`` and still be the
value of its ``TSB``; a mapping is still read by its keys (#2335)."""
from dataclasses import dataclass

import pytest
from frozendict import frozendict

from hgraph import TS, TSB, TSD, CompoundScalar, compute_node
from hgraph.test import eval_node


@dataclass
class _Order(CompoundScalar):
    qty: int
    items: tuple[str, ...]


@dataclass
class _Basket(CompoundScalar):
    qty: int

    def items(self):
        return [("qty", 99)]


_ORDER = {"qty": 1, "items": ("a", "b")}


@pytest.mark.parametrize(
    "source", [_Order(**_ORDER), dict(_ORDER), frozendict(_ORDER)], ids=["class", "dict", "frozendict"])
def test_a_field_named_items_is_published_from_each_source(source):
    @compute_node
    def publish(ts: TS[int]) -> TSB[_Order]:
        return source

    assert eval_node(publish, [1]) == [_ORDER]


def test_a_class_with_a_field_named_items_is_an_input():
    @compute_node
    def read(order: TSB[_Order]) -> TS[tuple[str, ...]]:
        return order["items"].value

    assert eval_node(read, [_Order(**_ORDER)]) == [("a", "b")]


def test_a_class_with_a_field_named_items_is_a_dictionary_element():
    @compute_node
    def publish(ts: TS[int]) -> TSD[str, TSB[_Order]]:
        return {"k": _Order(**_ORDER)}

    assert eval_node(publish, [1]) == [{"k": _ORDER}]


def test_a_method_named_items_is_not_called():
    @compute_node
    def publish(ts: TS[int]) -> TSB[_Basket]:
        return _Basket(ts.value)

    assert eval_node(publish, [1]) == [{"qty": 1}]
