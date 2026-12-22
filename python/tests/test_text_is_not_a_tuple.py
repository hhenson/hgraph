"""Text and bytes are one value, not a tuple of characters (#2468).

CPython counts ``str``, ``bytes`` and ``bytearray`` as sequences, so a
conversion that fills fields by position has to refuse them by name.
"""

from dataclasses import dataclass
from typing import Tuple

import hgraph as hg
import numpy as np
import pytest
from hgraph.test import eval_node


@dataclass(frozen=True)
class Names(hg.CompoundScalar):
    first: str
    second: str


REFUSED = [
    pytest.param(Tuple[str, str], "ab", id="str"),
    pytest.param(Tuple[str, str], "abc", id="longer-str"),
    pytest.param(Tuple[int, int], b"ab", id="bytes"),
    pytest.param(Tuple[int, int], bytearray(b"ab"), id="bytearray"),
    pytest.param(Tuple[Tuple[str, str], int], ("ab", 1), id="nested"),
    pytest.param(Names, "ab", id="bundle"),
    pytest.param(hg.Array[int, hg.Size[2]], b"ab", id="array"),
]


@pytest.mark.parametrize(("scalar", "value"), REFUSED)
def test_text_is_refused_where_fields_are_filled_by_position(scalar, value):
    @hg.graph
    def g(ts: hg.TS[scalar]) -> hg.TS[scalar]:
        return ts

    with pytest.raises(Exception, match="expects a Python list or tuple"):
        eval_node(g, [value])


@pytest.mark.parametrize("value", ["ab", ("ab", "c")], ids=["str", "nested"])
def test_text_is_refused_between_python_nodes(value):
    # A value that only Python nodes read keeps its Python form, which has its own check.
    scalar = Tuple[str, str] if isinstance(value, str) else Tuple[Tuple[str, str], str]

    @hg.compute_node
    def publish(ts: hg.TS[int]) -> hg.TS[scalar]:
        return value

    @hg.compute_node
    def read(ts: hg.TS[scalar]) -> hg.TS[str]:
        return repr(ts.value)

    @hg.graph
    def g(ts: hg.TS[int]) -> hg.TS[str]:
        return read(publish(ts))

    with pytest.raises(Exception, match="expects a Python list or tuple"):
        eval_node(g, [1])


@pytest.mark.parametrize("value", [(1, 2), [1, 2], range(1, 3), np.array([1, 2])], ids=["tuple", "list", "range", "numpy"])
def test_sequences_of_elements_still_fill_a_tuple(value):
    @hg.graph
    def g(ts: hg.TS[Tuple[int, int]]) -> hg.TS[Tuple[int, int]]:
        return ts

    assert eval_node(g, [value]) == [(1, 2)]
