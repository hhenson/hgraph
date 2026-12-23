"""The length a ``from_json`` message may give a list is a live setting (#2521)."""

import pytest

import hgraph as hg
from hgraph.test import eval_node


class Held(hg.TimeSeriesSchema):
    n: hg.TS[int]
    xs: hg.TSL[hg.TS[int], hg.Size[-1]]


@pytest.fixture(autouse=True)
def restored_limit():
    yield
    hg.set_json_list_size_limit(1_000_000)


@pytest.mark.parametrize(
    ("schema", "text", "field", "size"),
    [
        (hg.TSB[Held], '{"n": 7, "xs": {"size_modified": 4000000000000000000}}', "'xs.size_modified'", 4 * 10**18),
        (hg.TSB[Held], '{"n": 7, "xs": {"modified": {"4000000000000000000": 1}}}', "'xs.modified'", 4 * 10**18 + 1),
        (hg.TSB[Held], '{"n": 7, "xs": {"1000000": 1}}', "'xs'", 1_000_001),
        (hg.TSD[str, hg.TSB[Held]], '{"a": {"xs": {"size_modified": 1000001}}}', "'[].xs.size_modified'", 1_000_001),
        (hg.TSL[hg.TS[int], hg.Size[-1]], '{"size_modified": 1000001}', "'size_modified'", 1_000_001),
        (hg.TSL[hg.TS[int], hg.Size[-1]], '{"9223372036854775807": 1}', "a position", 2**63),
    ],
)
def test_the_error_names_the_field_the_size_and_the_setting(schema, text, field, size):
    @hg.graph
    def run(ts: hg.TS[str]) -> hg.TS[str]:
        return hg.exception_time_series(hg.from_json[schema](ts)).error_msg

    (message,) = eval_node(run, [text])
    assert (f"{field} would grow a list to {size} elements, "
            "above the limit of 1000000 that json_list_size_limit sets") in message


def test_a_running_graph_uses_the_new_limit_from_the_next_message():
    @hg.compute_node
    def limit(ts: hg.TS[object]) -> hg.TS[str]:
        hg.set_json_list_size_limit(ts.value)
        return '{"size_modified": 3}'

    @hg.graph
    def run(ts: hg.TS[object]) -> hg.TS[str]:
        return hg.exception_time_series(hg.from_json[hg.TSL[hg.TS[int], hg.Size[-1]]](limit(ts))).error_msg

    first, second, third = (eval_node(run, [2, "off", None]) + [None] * 3)[:3]
    assert "above the limit of 2 " in first
    assert second is None and third is None
    assert hg.json_list_size_limit() == 0


def test_a_delta_made_in_a_graph_is_not_limited():
    @hg.compute_node
    def grow(ts: hg.TS[int]) -> hg.TSL[hg.TS[int], hg.Size[-1]]:
        return tuple(range(ts.value))

    @hg.graph
    def run(ts: hg.TS[int]) -> hg.TS[int]:
        return hg.len_(grow(ts))

    hg.set_json_list_size_limit(2)
    assert eval_node(run, [5]) == [5]


@pytest.mark.parametrize("bad", [-1, 2**63, 2.5, "8", "OFF?", True, None])
def test_a_bad_limit_is_refused_and_the_last_good_one_stays(bad):
    assert hg.json_list_size_limit() == 1_000_000
    hg.set_json_list_size_limit(100)
    with pytest.raises(ValueError, match="0 or 'off'.*it stays 100"):
        hg.set_json_list_size_limit(bad)
    assert hg.json_list_size_limit() == 100
