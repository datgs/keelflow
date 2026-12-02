"""UI-independent operator contract (spec: docs/plans/active/flow-ui.md).

This package is the durable boundary between the engine and ANY operator
console. It knows nothing about React or rendering; it speaks in DTOs
(models), normalized graph structures (graph), and merged metadata series
(display, spec/08+09). The reference React client consumes exactly what
this layer emits — nothing more, nothing private.
"""
from .models import (
    DefinitionView,
    Edge,
    EntityDetail,
    GraphModel,
    Node,
    RunDetail,
    RunListItem,
    SeriesEntry,
    StepDetail,
)
from .service import UiContractService

__all__ = [
    "DefinitionView",
    "Edge",
    "EntityDetail",
    "GraphModel",
    "Node",
    "RunDetail",
    "RunListItem",
    "SeriesEntry",
    "StepDetail",
    "UiContractService",
]
