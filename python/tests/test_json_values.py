"""What JSON operators read and write for unset, mismatched and empty values."""

from dataclasses import dataclass

from frozendict import frozendict

import hgraph as hg
from hgraph.test import eval_node


@hg.graph
def item_by_index(text: hg.TS[str]) -> hg.TS[str]:
    return hg.json_encode[str](hg.json_decode(text)[0])


@hg.graph
def item_by_name(text: hg.TS[str]) -> hg.TS[str]:
    return hg.json_encode[str](hg.json_decode(text)["0"])


def test_an_index_reads_arrays_and_a_name_reads_objects():
    """hgraph#2365: ``[0]`` read the member ``"0"`` and ``["0"]`` the first element."""
    assert eval_node(item_by_index, ["[5]", '{"0": 6}']) == ["5", None]
    assert eval_node(item_by_name, ['{"0": 5}', "[6]"]) == ["5", None]


def test_an_unset_mapping_value_is_a_json_null():
    """hgraph#2365: it raised."""

    @hg.graph
    def g(x: hg.TS[frozendict[str, int]]) -> hg.TS[str]:
        return hg.json_encode[str](hg.combine[hg.TS[hg.JSON]](x=x))

    assert eval_node(g, [frozendict({"a": 1, "b": None})]) == ['{"x": {"a": 1, "b": null}}']


def test_an_empty_object_makes_a_bundle_valid_once():
    """hgraph#2501: a key read from ``{}`` stayed invalid."""

    class Quote(hg.TimeSeriesSchema):
        bid: hg.TS[int]

    @hg.compute_node
    def valid_keys(quotes: hg.TSD[str, hg.TSB[Quote]]) -> hg.TS[object]:
        return tuple(sorted(key for key, quote in quotes.items() if quote.valid))

    @hg.graph
    def g(text: hg.TS[str]) -> hg.TS[object]:
        return valid_keys(hg.from_json[hg.TSD[str, hg.TSB[Quote]]](text))

    assert eval_node(g, ['{"a":{}}', '{"a":{}}', '{"a":{"bid":1}}', '{"b":{}}']) == [
        ("a",),
        None,
        ("a",),
        ("a", "b"),
    ]


def test_const_reads_a_callable_bundle_as_a_bundle():
    """hgraph#2365: an instance with ``__call__`` was taken for a function."""

    @dataclass(frozen=True)
    class Scale(hg.CompoundScalar):
        factor: int

        def __call__(self, value):
            return value * self.factor

    @hg.graph
    def g() -> hg.TS[int]:
        return hg.const(Scale(factor=4)).factor

    assert eval_node(g) == [4]
