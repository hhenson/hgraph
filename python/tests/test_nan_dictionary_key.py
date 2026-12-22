import pytest

from hgraph import TS, TSD, to_json
from hgraph.test import eval_node


@pytest.mark.parametrize("delta", [False, True])
def test_to_json_publishes_a_nan_dictionary_key(delta):
    # A NaN key is unequal to itself, so it cannot identify a child of the
    # input by key; the child must still be read (hgraph#2115).
    assert eval_node(to_json[TSD[float, TS[int]]], [{float("nan"): 1}], delta=delta) == ['{"nan": 1}']
