"""Plain data types that cross Temporal boundaries (workflow inputs/outputs).

Step Functions analogy: these are the JSON "execution input" and "output"
documents. Temporal serializes them for you; dataclasses work out of the box.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass
class WorkItem:
    """What the event-bus listener receives for a Datadog case."""

    case_id: str
    title: str
    service: str
    severity: str
    opened_at: str  # ISO-8601
    incident: str  # which mock scenario the fake Datadog serves


@dataclass
class TriageRequest:
    """Input to the per-case parent workflow."""

    work_item: WorkItem
    followups: list[str] = field(default_factory=list)
    followup_budget_seconds: int = 60


@dataclass
class AgentRequest:
    """Input to one agent run (one LangGraph graph, one child workflow)."""

    agent: str
    work_item: WorkItem
    prior_findings: dict[str, Any] | None = None


def initial_state(req: AgentRequest) -> dict[str, Any]:
    """The LangGraph input state for one agent run."""
    return {
        "agent": req.agent,
        "case": asdict(req.work_item),
        "prior_findings": req.prior_findings,
        "degraded": False,
        "gaps": [],
    }


@dataclass
class AgentResult:
    agent: str
    status: str  # "completed" | "timed_out" | "failed"
    verdict: dict[str, Any] | None = None
    degraded: bool = False
    notebook: str | None = None
    error: str | None = None
