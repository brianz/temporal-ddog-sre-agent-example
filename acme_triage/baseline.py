"""Baseline: Acme's *current* design, for contrast only.

One workflow, one Activity (`invoke_agent`). That Activity runs the whole
LangGraph graph in-process with plain LangGraph, the way a remote agent service
does behind its gRPC stream. Temporal sees one opaque step; if the worker
dies at step 3 of 4, the retry starts again at step 1.

Step Functions analogy: a state machine with exactly one Task state that
calls a service which runs an eight-step pipeline internally.
"""

from __future__ import annotations

from datetime import timedelta

from temporalio import activity, workflow
from temporalio.common import RetryPolicy

from acme_triage.models import AgentRequest, AgentResult, initial_state

with workflow.unsafe.imports_passed_through():
    # Activity-only dependencies; pass through so the workflow sandbox
    # doesn't re-import LangChain/Ollama on every workflow run.
    from acme_triage.graphs import build_agent_graph
    from acme_triage.nodes import heartbeating, log


@activity.defn
async def invoke_agent(req: AgentRequest) -> AgentResult:
    log(
        "invoke_agent",
        f"attempt {activity.info().attempt}: running the WHOLE {req.agent} graph "
        "in-process (like a remote agent service)",
    )
    # A fresh StateGraph, compiled by plain LangGraph: no plugin, so every
    # node runs right here inside this one Activity.
    app = build_agent_graph(req.agent).compile()
    async with heartbeating():  # like forwarding the gRPC stream's heartbeats
        final = await app.ainvoke(initial_state(req))
    return AgentResult(
        agent=req.agent,
        status="completed",
        verdict=final.get("verdict"),
        degraded=final.get("degraded", False),
        notebook=final.get("notebook"),
    )


@workflow.defn
class BaselineWorkflow:
    """Mirrors their ProcessCaseWorkflow: a durable doorway, one step."""

    @workflow.run
    async def run(self, req: AgentRequest) -> AgentResult:
        result = await workflow.execute_activity(
            invoke_agent,
            req,
            start_to_close_timeout=timedelta(minutes=10),
            heartbeat_timeout=timedelta(seconds=10),
            retry_policy=RetryPolicy(maximum_attempts=3),
            summary="invoke_agent (entire graph, opaque to Temporal)",
        )
        # Same memo keys as CaseAgentWorkflow, but the workflow only sees one
        # step, so there's only one audit entry, written at the very end.
        verdict = result.verdict or {}
        workflow.upsert_memo(
            {
                "audit_seq": 1,
                "audit_step": "invoke_agent",
                "audit_outcome": f"{verdict.get('category')} (confidence {verdict.get('confidence', 0):.2f})",
            }
        )
        return result
