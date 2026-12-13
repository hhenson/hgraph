"""hgraph#2045: a null conversion-slot result preserves any pending Python exception.

``set_to_python`` builds a ``frozenset`` via ``PyFrozenSet_New``. When hashing an
element during export fails in CPython, the slot returns null with a pending
Python exception; ``take`` must propagate that exception rather than replacing it
with a C++ logic error.
"""

import hgraph as hg
import pytest
from hgraph.test import eval_node


class _FailingExportHash:
    def __init__(self):
        self.fail_hash = False

    def __hash__(self):
        if self.fail_hash:
            raise ValueError("hash failed on export")
        return 42

    def __eq__(self, other):
        return self is other


def test_null_conversion_slot_preserves_pending_python_exception_in_node():
    item = _FailingExportHash()

    @hg.compute_node
    def read_set(ts: hg.TS[frozenset[object]]) -> hg.TS[str]:
        item.fail_hash = True
        with pytest.raises(ValueError, match="hash failed on export"):
            _ = ts.value
        return "preserved"

    assert eval_node(read_set, [frozenset({item})]) == ["preserved"]


def test_null_conversion_slot_preserves_pending_python_exception_as_node_cause():
    item = _FailingExportHash()

    @hg.compute_node
    def read_set(ts: hg.TS[frozenset[object]]) -> hg.TS[int]:
        item.fail_hash = True
        _ = ts.value
        return 1

    with pytest.raises(RuntimeError) as exc_info:
        eval_node(read_set, [frozenset({item})])

    assert isinstance(exc_info.value.__cause__, ValueError)
    assert "hash failed on export" in str(exc_info.value.__cause__)
