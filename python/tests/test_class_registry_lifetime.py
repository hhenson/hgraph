"""A Python class is never taken for a freed one that had its address.

The bridge finds a class by its address, so a class it has an entry for keeps
that address for as long as the entry stands (hgraph#2538).
"""
import gc
import weakref
from enum import Enum, IntEnum

import hgraph as hg
from hgraph import TS
from hgraph._types import _value_type
from hgraph.test import eval_node

# How soon a freed class's address is given out again is the allocator's choice.
# The figure only ends the search.
_ATTEMPTS = 20_000


def _class_at_address_of(forgotten, make):
    """A class from ``make`` at the address ``forgotten`` had, or ``None`` when
    that class still holds it. ``forgotten`` is ``(address, weak reference)``."""
    address, reference = forgotten
    gc.collect()
    if reference() is not None:
        return None
    others = []  # kept, so that each class gets an address of its own
    for _ in range(_ATTEMPTS):
        candidate = make()
        if id(candidate) == address:
            return candidate
        others.append(candidate)
    raise AssertionError("the class was freed, but no other class got its address")


def _constant_type(value):
    """The type ``const`` gives a value: conversion without a schema."""
    types = []

    @hg.graph
    def publish():
        port = hg.const(value)
        types.append(port.output_type)
        hg.null_sink(port)

    eval_node(publish)
    return types[0]


def test_a_plain_class_is_not_taken_for_a_replaced_enum():
    def declare_enum():
        return Enum("Side", {"BUY": 1, "SELL": 2}, module="class_lifetime", qualname="Side")

    def declare_plain():
        class Order:
            def __init__(self, qty):
                self.qty = qty

        return Order

    first = declare_enum()
    _value_type(first)
    forgotten = id(first), weakref.ref(first)
    del first
    _value_type(declare_enum())  # takes over the type, so nothing else needs the first

    order = _class_at_address_of(forgotten, declare_plain) or declare_plain()

    @hg.compute_node
    def total(o: TS[order]) -> TS[int]:
        return o.value.qty * 2

    assert eval_node(total, [order(3), order(5)]) == [6, 10]


def test_an_enum_is_not_taken_for_a_class_without_a_scalar_type():
    def declare_enum():
        return IntEnum("Level", {"LOW": 1, "HIGH": 2}, module="class_lifetime", qualname="Level")

    class Untyped(hg.TimeSeriesSchema):
        value: TS[int]

    # The DSL has no scalar type for a time-series schema. It is asked once.
    assert _constant_type(Untyped()) == TS[object]
    forgotten = id(Untyped), weakref.ref(Untyped)
    del Untyped

    level = _class_at_address_of(forgotten, declare_enum) or declare_enum()

    # Were the DSL not asked about this class, its members would be plain ints.
    inferred = _constant_type(level.LOW)
    assert inferred != TS[int]
    assert inferred == TS[level]
