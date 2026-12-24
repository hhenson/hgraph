"""What a worker process imports for test_released_checkpoints.py.

The images sign the names in this module, so they stay as they are.
"""
import dataclasses
from datetime import timedelta

import hgraph as hg


@dataclasses.dataclass(frozen=True)
class WorkerConfig(hg.CompoundScalar):
    period: timedelta


@hg.compute_node
def configured_period(ts: hg.TS[int], config: WorkerConfig) -> hg.TS[timedelta]:
    return config.period


@hg.graph
def lasting_child(ts: hg.TS[int], config: WorkerConfig) -> hg.TS[timedelta]:
    return configured_period(ts, config)
