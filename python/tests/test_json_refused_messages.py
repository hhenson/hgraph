"""A message ``from_json`` refuses leaves nothing in the output (#2506).

Error capture keeps the graph running after such a message, so what an earlier
part of it had written would show in the next good one.
"""

import pytest

import hgraph as hg
from hgraph.test import eval_node


class Marked(hg.TimeSeriesSchema):
    n: hg.TS[int]
    sets: hg.TSL[hg.TSS[int], hg.Size[1]]
    dicts: hg.TSL[hg.TSD[str, hg.TS[int]], hg.Size[1]]


@hg.compute_node
def held(value: hg.TSB[Marked]) -> hg.TS[str]:
    parts = [value.n.value if value.n.valid else None]
    parts.append(sorted(value.sets[0].value) if value.sets[0].valid else None)
    parts.append(dict(value.dicts[0].value) if value.dicts[0].valid else None)
    return repr(parts)


@hg.graph
def read(text: hg.TS[str]) -> hg.TSL[hg.TS[str], hg.Size[2]]:
    value = hg.from_json[hg.TSB[Marked]](text)
    failed = hg.exception_time_series(value).error_msg
    return hg.TSL.from_ts(held(value), failed)


@pytest.mark.parametrize("position", ['{"0": %s}', '{"modified": {"0": %s}}'])
@pytest.mark.parametrize("field, delta, kind", [
    ("sets", '{"added": [9]}', "set"),
    ("sets", '{"removed": [9], "added": null}', "set"),
    ("dicts", '{"modified": {"a": 9}}', "dictionary"),
    ("dicts", '{"removed": ["a"], "modified": null}', "dictionary"),
])
def test_a_delta_with_a_missing_field_writes_no_earlier_bundle_field(field, delta, kind, position):
    bad = '{"n": 7, "%s": %s}' % (field, position % delta)
    first, refused, last = eval_node(
        read, ['{"n": 1}', bad, '{"sets": [[10]], "dicts": [{"b": 2}]}'])
    assert first == {0: "[1, None, None]"}
    assert list(refused) == [1]
    assert f"a {kind} delta requires its" in refused[1]
    assert last == {0: "[1, [10], {'b': 2}]"}


def test_a_complete_delta_is_taken():
    assert eval_node(read, [
        '{"sets": [[1]], "dicts": [{"a": 1}]}',
        '{"n": 7, "sets": {"0": {"added": [2], "removed": [1]}},'
        ' "dicts": {"0": {"modified": {"b": 2}, "removed": ["a"]}}}',
    ]) == [{0: "[None, [1], {'a': 1}]"}, {0: "[7, [2], {'b': 2}]"}]


@pytest.mark.parametrize("bad", ['{"typo": [7]}', '{"added": [8], "typo": [7]}', '{"": [7]}'])
def test_a_set_delta_with_an_unknown_field_is_refused(bad):
    """It is a mistake, not a removal (#2502)."""
    @hg.graph
    def read_set(text: hg.TS[str]) -> hg.TSL[hg.TS[str], hg.Size[2]]:
        value = hg.from_json[hg.TSS[int]](text)
        failed = hg.exception_time_series(value).error_msg
        return hg.TSL.from_ts(members(value), failed)

    first, refused, last = eval_node(
        read_set, ["[7]", bad, '{"added": [9], "removed": []}'])
    assert first == {0: "[7]"}
    assert list(refused) == [1]
    assert 'expected "added" or "removed" in a set delta' in refused[1]
    assert last == {0: "[7, 9]"}


@hg.compute_node
def members(value: hg.TSS[int]) -> hg.TS[str]:
    return repr(sorted(value.value))
