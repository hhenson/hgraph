"""hgraph#2043: a Python conversion that fails part way publishes nothing.

Each failing source converts its first field and rejects a later one. The
published value and its modification time must both survive, whether the node
writes ``_output`` itself or returns the value.
"""

from dataclasses import dataclass
from typing import Tuple

import hgraph as hg
import pytest
from hgraph.test import eval_node


@dataclass(frozen=True)
class Pair(hg.CompoundScalar):
    first: int
    second: int


@dataclass(frozen=True)
class Nested(hg.CompoundScalar):
    pair: Pair
    rest: Tuple[int, int]


@dataclass(frozen=True)
class Animal(hg.CompoundScalar):
    legs: int


@dataclass(frozen=True)
class Cat(Animal):
    lives: int


@dataclass(frozen=True)
class Dog(Animal):
    tricks: int


CASES = [
    pytest.param(Tuple[int, int], (1, 2), (3, "four"), id="tuple"),
    pytest.param(Pair, Pair(1, 2), Pair(3, "four"), id="bundle"),
    pytest.param(Pair, Pair(1, 2), {"first": 3, "second": "four"}, id="bundle-from-dict"),
    pytest.param(
        Nested,
        Nested(Pair(1, 2), (3, 4)),
        Nested(Pair(5, 6), (7, "eight")),
        id="nested",
    ),
    pytest.param(Animal, Cat(4, 9), Cat(3, "four"), id="same-alternative"),
    pytest.param(Animal, Cat(4, 9), Dog(3, "four"), id="other-alternative"),
]


@pytest.mark.parametrize(("scalar", "good", "bad"), CASES)
def test_failed_output_assignment_keeps_value_and_modification_time(scalar, good, bad):
    observed = []

    @hg.compute_node
    def publish(
        step: hg.TS[int], _output: hg.TS_OUT[scalar] = None
    ) -> hg.TS[scalar]:
        if step.value == 1:
            _output.value = good
        else:
            with pytest.raises(Exception):
                _output.value = bad
        observed.append((_output.value, _output.last_modified_time, _output.modified))

    eval_node(publish, [1, 2])

    (first, first_time, _), (after, after_time, modified) = observed
    assert first == good
    assert after == good
    assert type(after) is type(first)
    assert after_time == first_time
    assert not modified


@pytest.mark.parametrize(("scalar", "good", "bad"), CASES)
def test_failed_node_result_keeps_value_and_modification_time(scalar, good, bad):
    observed = []

    @hg.compute_node
    def publish(
        step: hg.TS[int], _output: hg.TS_OUT[scalar] = None
    ) -> hg.TS[scalar]:
        if step.value == 1:
            return good
        if step.value == 2:
            observed.append((_output.value, _output.last_modified_time))
            return bad
        observed.append((_output.value, _output.last_modified_time))

    @hg.graph
    def guarded(step: hg.TS[int]) -> hg.TS[bool]:
        return hg.valid(hg.try_except(publish, step).exception)

    eval_node(guarded, [1, 2, 3])

    (before, before_time), (after, after_time) = observed
    assert before == good
    assert after == good
    assert type(after) is type(before)
    assert after_time == before_time
