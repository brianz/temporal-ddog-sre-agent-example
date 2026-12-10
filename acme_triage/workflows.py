"""Workflows: the proposed design.

    TriageWorkflow (one per case, ID = case-<id>)
      ├── CaseAgentWorkflow "compliance"          (child, runs the graph)
      └── in parallel, within a time budget:
          ├── CaseAgentWorkflow "change_correlation"
          └── CaseAgentWorkflow "capacity"

Step Functions analogy: TriageWorkflow is a state machine whose steps are
nested executions (`StartExecution.sync`); the parallel part is a Parallel
state with a timeout. The difference is that it's plain Python, and the
"state machine" for each agent is derived from their existing LangGraph code.

Workflow code is *replayed* after a crash: the worker re-runs this code from
the top, and Temporal feeds back the recorded results of every step that
already finished. So workflow code must be deterministic. All I/O lives in
the graph's activity nodes.
"""

from __future__ import annotations

import asyncio

from temporalio import workflow
from temporalio.exceptions import ChildWorkflowError

with workflow.unsafe.imports_passed_through():
    from temporalio.langgraph import graph

from acme_triage.models import (
    AgentRequest,
    AgentResult,
    TriageRequest,
    initial_state,
)


def _outcome(node: str, update: dict) -> tuple[str, str]:
    """(step, one-line summary) of what a graph node just did, for the memo."""
    if update.get("degraded"):
        # Update from the error handler (continue_degraded), which LangGraph
        # reports under its own node name. Name the node that failed instead.
        failed, _, cause = update["gaps"][0].partition(": ")
        return failed, f"failed, continuing degraded: {cause}"
    if v := update.get("verdict"):
        return node, f"{v['category']} (confidence {v['confidence']:.2f})"
    if a := update.get("analysis"):
        return node, f"{len(a['anomalies'])} anomalies, {len(a['correlated_changes'])} correlated changes"
    if nb := update.get("notebook"):
        return node, nb
    if "evidence" in update:
        return node, "evidence collected"
    return node, "done"


@workflow.defn
class CaseAgentWorkflow:
    """Runs one agent's LangGraph graph for one case."""

    def __init__(self) -> None:
        self._seq = 0

    def _audit(self, step: str, outcome: str) -> None:
        # Memo: small, non-indexed key/values on the workflow execution, shown
        # in the UI and in `temporal workflow describe`. Upsert replaces only
        # the keys given, so the memo holds the LATEST step; every upsert is
        # also a WorkflowPropertiesModified event, so history keeps all of them.
        self._seq += 1
        workflow.upsert_memo(
            {"audit_seq": self._seq, "audit_step": step, "audit_outcome": outcome}
        )
        workflow.logger.info(f"[memo] #{self._seq} {step}: {outcome}")

    @workflow.run
    async def run(self, req: AgentRequest) -> AgentResult:
        workflow.logger.info(f"[workflow] {req.agent} agent starting")

        # graph(name) returns the StateGraph registered with LangGraphPlugin on
        # the worker. Each activity node becomes an Activity in this workflow's
        # history. No Postgres checkpointer: the event history *is* the
        # checkpoint. astream() instead of ainvoke() so the workflow sees each
        # node finish ("updates") as well as the final state ("values").
        app = graph(req.agent).compile()
        final = initial_state(req)
        async for mode, chunk in app.astream(final, stream_mode=["updates", "values"]):
            if mode == "values":
                final = chunk
                continue
            for node, update in chunk.items():
                # Activities can't have a memo. The workflow records the
                # activity's result in its own memo as soon as it completes.
                self._audit(*_outcome(node, update or {}))

        verdict = final.get("verdict") or {}
        workflow.upsert_memo(
            {
                "verdict_category": verdict.get("category"),
                "confidence": verdict.get("confidence"),
                "degraded": final.get("degraded", False),
            }
        )

        return AgentResult(
            agent=req.agent,
            status="completed",
            verdict=final.get("verdict"),
            degraded=final.get("degraded", False),
            notebook=final.get("notebook"),
        )


@workflow.defn
class TriageWorkflow:
    """Per-case orchestrator. Replaces chaining agents through the event bus."""

    @workflow.run
    async def run(self, req: TriageRequest) -> dict:
        wf_id = workflow.info().workflow_id

        # The starter set this workflow's memo at start; read it back and
        # hand it to every child, plus which agent the child is.
        start_memo = dict(workflow.memo())
        workflow.logger.info(f"[memo] received at start: {start_memo}")

        # 1. Compliance first. A child workflow is a durable function call:
        #    its result comes straight back, and failures propagate.
        workflow.upsert_memo({"phase": "compliance"})
        compliance: AgentResult = await workflow.execute_child_workflow(
            CaseAgentWorkflow.run,
            AgentRequest("compliance", req.work_item),
            id=f"{wf_id}-compliance",
            static_summary="compliance agent",
            memo={**start_memo, "agent": "compliance"},
        )

        # 2. Optional follow-ups, fanned out in parallel, each handed the
        #    compliance verdict directly (no round trip through the event bus).
        followups: list[AgentResult] = []
        if req.followups:
            workflow.upsert_memo({"phase": "followups"})
            handles = {
                agent: await workflow.start_child_workflow(
                    CaseAgentWorkflow.run,
                    AgentRequest(
                        agent, req.work_item, prior_findings=compliance.verdict
                    ),
                    id=f"{wf_id}-{agent}",
                    static_summary=f"{agent} agent (follow-up)",
                    memo={**start_memo, "agent": agent},
                )
                for agent in req.followups
            }
            workflow.logger.info(
                f"[workflow] fan-out: {', '.join(handles)} "
                f"(budget {req.followup_budget_seconds}s)"
            )

            # 3. Fan-in with a time budget. workflow.wait() with a timeout is
            #    backed by a durable timer, so the budget survives crashes too.
            _, pending = await workflow.wait(
                handles.values(), timeout=req.followup_budget_seconds
            )

            for agent, handle in handles.items():
                if handle in pending:
                    workflow.logger.info(f"[workflow] {agent} over budget, cancelling")
                    handle.cancel()
                    try:
                        await handle  # let the child finish cancelling cleanly
                    except ChildWorkflowError, asyncio.CancelledError:
                        pass
                    followups.append(
                        AgentResult(
                            agent,
                            "timed_out",
                            error=f"exceeded {req.followup_budget_seconds}s budget",
                        )
                    )
                    continue
                try:
                    followups.append(handle.result())
                except ChildWorkflowError as e:
                    followups.append(AgentResult(agent, "failed", error=str(e.cause)))

            workflow.logger.info(
                "[workflow] fan-in: "
                + ", ".join(f"{r.agent}={r.status}" for r in followups)
            )

        workflow.upsert_memo(
            {
                "phase": "done",
                "verdict_category": (compliance.verdict or {}).get("category"),
                "followups": {r.agent: r.status for r in followups} or None,
            }
        )
        return {
            "case_id": req.work_item.case_id,
            "compliance": compliance,
            "followups": followups,
        }
