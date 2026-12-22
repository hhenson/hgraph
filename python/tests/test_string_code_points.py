"""String length and positions count code points, as Python's ``str`` does (#2295)."""

import pytest

import hgraph as hg
from hgraph import TS
from hgraph.test import eval_node

TEXT = "a\u00e9\u65e5\U0001f600"  # one, two, three and four bytes in UTF-8


@hg.graph
def item(ts: TS[str], index: TS[int]) -> TS[str]:
    return ts[index]


@hg.graph
def part(ts: TS[str], start: TS[int], end: TS[int]) -> TS[str]:
    return hg.substr(ts, start, end)


@hg.graph
def length(ts: TS[str]) -> TS[int]:
    return hg.len_(ts)


@pytest.mark.parametrize("text", [TEXT, "\u00e9", "abc", ""])
def test_len_counts_code_points(text):
    assert eval_node(length, [text]) == [len(text)]


@pytest.mark.parametrize("index", range(-4, 4))
def test_item_is_one_code_point(index):
    assert eval_node(item, [TEXT], [index]) == [TEXT[index]]


@pytest.mark.parametrize("index", [4, -5])
def test_item_out_of_range_fails(index):
    with pytest.raises(Exception, match="index out of range"):
        eval_node(item, [TEXT], [index])


@pytest.mark.parametrize("start", [-9, -3, -1, 0, 1, 3, 4, 9])
@pytest.mark.parametrize("end", [-9, -3, -1, 0, 1, 3, 4, 9])
def test_substr_slices_code_points(start, end):
    assert eval_node(part, [TEXT], [start], [end]) == [TEXT[start:end]]
