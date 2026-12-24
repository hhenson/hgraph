"""``EvaluationTrace.set_print_all_values`` over the packed inputs of a Python node."""

import re

from hgraph import TS, TSS, compute_node, graph
from hgraph.test import EvaluationTrace, eval_node


def _traced_inputs(capfd, print_all_values):
    @compute_node(valid=("a",))
    def traced(a: TS[int], b: TS[int], c: TSS[int]) -> TS[int]:
        return a.value

    @graph
    def g(a: TS[int], b: TS[int], c: TSS[int]) -> TS[int]:
        return traced(a, b, c)

    EvaluationTrace.set_use_logger(False)
    EvaluationTrace.set_print_all_values(print_all_values)
    try:
        capfd.readouterr()
        eval_node(g, [1, 2], [None, 7], [{4}, None], __trace__={"filter": "traced", "start": False, "stop": False})
        output = capfd.readouterr().out
    finally:
        EvaluationTrace.set_print_all_values(False)
        EvaluationTrace.set_use_logger(True)
    return re.findall(r"\*inputs\*=(.*)\) \[IN\]", output)


def test_print_all_values_shows_valid_inputs_that_did_not_tick(capfd):
    """hgraph#2336: the packed inputs are printed one by one."""
    assert _traced_inputs(capfd, True) == [
        "{'args': {'_0': 1, '_1': <UnSet>, '_2': {'added': {4}, 'removed': {}}}}",
        "{'args': {'_0': 2, '_1': 7, '_2': {4}}}",
    ]


def test_only_ticked_inputs_are_printed_by_default(capfd):
    assert _traced_inputs(capfd, False) == [
        "{'args': {'_0': 1, '_1': <null>, '_2': {'added': {4}, 'removed': {}}}}",
        "{'args': {'_0': 2, '_1': 7, '_2': <null>}}",
    ]
