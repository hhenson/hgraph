"""A recovering component input loses its value when the live producer clears it (#2300)."""

import pytest

from hgraph import (
    IN_MEMORY,
    MIN_ST,
    MIN_TD,
    TS,
    TSB,
    TSD,
    GlobalState,
    RecordReplayContext,
    RecordReplayEnum,
    TimeSeriesSchema,
    component,
    compute_node,
    graph,
    set_record_replay_model,
)
from hgraph.test import eval_node


class Pair(TimeSeriesSchema):
    a: TS[int]
    b: TS[int]


@compute_node
def _scalar(command: TS[int], _output=None) -> TS[int]:
    if command.value < 0:
        _output.invalidate()
    else:
        return command.value


@compute_node(valid=tuple())
def _dictionary(a: TS[int], b: TS[int], _output=None) -> TSD[str, TS[int]]:
    for key, command in (("a", a), ("b", b)):
        if command.modified:
            if command.value < 0:
                _output[key].invalidate()
            else:
                _output.get_or_create(key).value = command.value


@compute_node(valid=tuple())
def _describe_scalar(ts: TS[int], cycle: TS[int]) -> TS[str]:
    return str(ts.value) if ts.valid else "-"


@compute_node(valid=tuple())
def _describe_pair(ts: TSB[Pair], cycle: TS[int]) -> TS[str]:
    return "".join(str(item.value) if item.valid else "-" for item in (ts.a, ts.b))


@compute_node(valid=tuple())
def _describe_dictionary(ts: TSD[str, TS[int]], cycle: TS[int]) -> TS[str]:
    return "".join(str(ts[key].value) if ts[key].valid else "-" for key in ("a", "b"))


@component(recordable_id="calc")
def _scalar_component(ts: TS[int], cycle: TS[int]) -> TS[str]:
    return _describe_scalar(ts, cycle)


@component(recordable_id="calc")
def _pair_component(ts: TSB[Pair], cycle: TS[int]) -> TS[str]:
    return _describe_pair(ts, cycle)


@component(recordable_id="calc")
def _dictionary_component(ts: TSD[str, TS[int]], cycle: TS[int]) -> TS[str]:
    return _describe_dictionary(ts, cycle)


@graph
def scalar(a: TS[int], b: TS[int], cycle: TS[int]) -> TS[str]:
    return _scalar_component(_scalar(a), cycle)


@graph
def bundle(a: TS[int], b: TS[int], cycle: TS[int]) -> TS[str]:
    return _pair_component(TSB[Pair].from_ts(a=_scalar(a), b=_scalar(b)), cycle)


@graph
def dictionary(a: TS[int], b: TS[int], cycle: TS[int]) -> TS[str]:
    return _dictionary_component(_dictionary(a, b), cycle)


def _run(harness, mode, a, b, **options):
    with RecordReplayContext(mode=mode):
        return eval_node(harness, a=a, b=b, cycle=list(range(len(a))), **options)


@pytest.mark.parametrize("harness", [scalar, bundle, dictionary])
def test_recover_shows_what_the_live_producer_cleared(harness):
    a, b = [5, None, -1, None, 8, None], [6, None, None, -1, None, 9]
    with GlobalState() as state:
        set_record_replay_model(IN_MEMORY)
        plain = _run(harness, RecordReplayEnum.RECORD, a, b)
        recorded = str(state.get(":memory:calc.ts"))
    assert "-" in "".join(plain)
    with GlobalState():
        set_record_replay_model(IN_MEMORY)
        assert _run(harness, RecordReplayEnum.RECOVER, a, b) == plain
    with GlobalState() as state:
        set_record_replay_model(IN_MEMORY)
        assert _run(harness, RecordReplayEnum.RECOVER | RecordReplayEnum.RECORD, a, b) == plain
        assert str(state.get(":memory:calc.ts")) == recorded


@pytest.mark.parametrize(
    "harness, quiet, cleared",
    [
        (scalar, ["5"] * 4, ["5", "7", "-", "-"]),
        (bundle, ["56"] * 4, ["56", "76", "-6", "-6"]),
        (dictionary, ["56"] * 4, ["56", "76", "-6", "-6"]),
    ],
)
def test_a_clear_overrides_the_seed_only_where_the_live_input_ticked(harness, quiet, cleared):
    nothing = [None] * 4
    for a, expected in ((nothing, quiet), ([None, 7, -1, None], cleared)):
        with GlobalState():
            set_record_replay_model(IN_MEMORY)
            _run(harness, RecordReplayEnum.RECORD, [5], [6])
            assert _run(harness, RecordReplayEnum.RECOVER, a, nothing,
                        __start_time__=MIN_ST + MIN_TD * 10) == expected
