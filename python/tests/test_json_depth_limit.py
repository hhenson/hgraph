"""The depth limit of the JSON reader is a live setting (#2318)."""

import pytest

import hgraph as hg
from hgraph.test import eval_node


@pytest.fixture(autouse=True)
def restored_limit():
    yield
    hg.set_json_depth_limit(512)


def test_a_running_graph_uses_the_new_limit_from_the_next_message():
    @hg.compute_node
    def limit(ts: hg.TS[int]) -> hg.TS[str]:
        hg.set_json_depth_limit(ts.value)
        return '{"a": [[1]]}'

    @hg.graph
    def run(ts: hg.TS[int]) -> hg.TS[str]:
        read = hg.from_json[hg.TS[dict[str, tuple[tuple[int, ...], ...]]]](limit(ts))
        return hg.exception_time_series(read).error_msg

    first, second, third = eval_node(run, [3, 2, 3, None])[:3]
    assert first is None and third is None
    assert "nesting depth limit of 2 exceeded" in second


@pytest.mark.parametrize("bad", [0, -1, 513, 2.5, "8", None])
def test_a_bad_limit_is_refused_and_the_last_good_one_stays(bad):
    assert hg.json_depth_limit() == 512
    hg.set_json_depth_limit(100)
    with pytest.raises(ValueError, match="from 1 to 512.*it stays 100"):
        hg.set_json_depth_limit(bad)
    assert hg.json_depth_limit() == 100
