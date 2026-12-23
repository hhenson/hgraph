"""Canonical suite configuration.

The repository enables the Polars compatibility boundary for normal source-tree
use. Most tests assert the canonical Arrow representation directly, so collect
them with that compatibility veneer disabled. Dedicated Polars tests enable it
explicitly and separately verify the repository default in a clean subprocess.
"""

import os

import pytest


os.environ["HGRAPH_POLARS_FRAMES"] = "false"

_MAX_NODE_ID = "max_node_id_length"


def pytest_addoption(parser):
    parser.addini(
        _MAX_NODE_ID,
        "Longest test node ID, in characters, that collection accepts",
        default="1000",
    )


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(config, items):
    """Refuse a node ID that would fail only on Windows.

    pytest puts the node ID in ``PYTEST_CURRENT_TEST``, and Windows refuses an
    environment variable longer than 32767 characters. Runs first, so that the
    tests ``-m`` and ``-k`` leave out are checked too.
    """
    value = config.getini(_MAX_NODE_ID)
    try:
        limit = int(value)
    except ValueError:
        limit = 0
    if limit < 1:
        raise pytest.UsageError(
            f"pytest ini option {_MAX_NODE_ID} must be a positive integer, not {value!r}")
    too_long = [item.nodeid for item in items if len(item.nodeid) > limit]
    if too_long:
        raise pytest.UsageError(
            f"{len(too_long)} test node ID(s) are longer than {limit} characters "
            f"(pytest ini option {_MAX_NODE_ID}); give the parametrize short ids=:\n"
            + "\n".join(f"  {len(nodeid)} characters: {nodeid[:120]}..."
                        for nodeid in too_long))
