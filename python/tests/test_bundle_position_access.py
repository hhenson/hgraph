"""A bundle position past its last field is an ``IndexError`` (#2326)."""
import pytest

from hgraph import TS, TSB, TimeSeriesSchema, compute_node
from hgraph.test import eval_node


class _Pair(TimeSeriesSchema):
    a: TS[int]
    b: TS[int]


@pytest.mark.parametrize("index", [2, 3, 50, 1_000_000])
def test_bundle_input_position_past_the_last_field_raises(index):
    @compute_node
    def read(v: TSB[_Pair]) -> TS[bool]:
        with pytest.raises(IndexError):
            v[index]
        return v[1].value == 2

    assert eval_node(read, [{"a": 1, "b": 2}]) == [True]


@pytest.mark.parametrize("index", [2, 3, 50, 1_000_000])
def test_bundle_output_position_past_the_last_field_raises(index):
    @compute_node
    def read(ts: TS[int], _output: TSB[_Pair] = None) -> TSB[_Pair]:
        with pytest.raises(IndexError):
            _output[index]
        return {"a": ts.value}

    assert eval_node(read, [1]) == [{"a": 1}]
