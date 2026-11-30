"""Point-wise delivery of a cold object to several readers.

Public surface:

* :class:`~pointwise_delivery.source.ObjectSource` -- the catalogue + byte
  source, with re-versioning and fault hooks.
* :class:`~pointwise_delivery.model.ClientSpec` -- a reader's request
  (range, policy, pinned version, cancellation).
* :func:`~pointwise_delivery.engine.run_simulation` -- one source, several
  readers, one shared fill.
* :mod:`pointwise_delivery.report` -- timeline and policy comparison.
"""

from .cache import FrameCache
from .engine import Engine, run_simulation
from .model import (ClientSpec, DeliveryError, FillStats, IntegrityError,
                    ObjectSpec, ServedRecord, SimulationResult,
                    SupersededError, compute_digest, make_spec)
from .report import compare_policies, render_timeline
from .source import ObjectSource, SourceHook, SourceUnavailable

__all__ = [
    "FrameCache", "Engine", "run_simulation",
    "ClientSpec", "DeliveryError", "FillStats", "IntegrityError",
    "ObjectSpec", "ServedRecord", "SimulationResult", "SupersededError",
    "compute_digest", "make_spec",
    "compare_policies", "render_timeline",
    "ObjectSource", "SourceHook", "SourceUnavailable",
]
