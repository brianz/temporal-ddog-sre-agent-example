"""LangGraph node functions shared by every agent.

These are ordinary LangGraph nodes: `state in -> partial state update out`.
They don't know whether they run as a Temporal Activity (plugin variant) or
inside one big Activity (baseline variant). The graph definition in
graphs.py decides that per node through `execute_in`.

Environment knobs (set them on the worker):

    OLLAMA_MODEL=qwen2.5:7b        model served by local Ollama
    OLLAMA_HOST=http://localhost:11434
    LLM_FLAKY=1                    llm_reasoning fails intermittently (simulated 429)
    LLM_FAILURE_RATE=0.5           probability of that failure per attempt
    DEMO_LLM_DELAY_SECONDS=0       hold N seconds before the model call, giving you
                                   time to kill the worker mid-step
    NOTEBOOK_FAIL_AFTER_WRITE=1    write_notebook creates the notebook, then fails
                                   (attempt 1 only), to show the idempotency guard
    SLOW_AGENT=capacity            make one follow-up agent blow its time budget
    SLOW_AGENT_SECONDS=300
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import random
import statistics
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

from langchain_ollama import ChatOllama
from pydantic import BaseModel, Field
from temporalio import activity, workflow
from temporalio.exceptions import ApplicationError
from typing_extensions import TypedDict

from acme_triage import mock_datadog

NOTEBOOK_DIR = Path(__file__).resolve().parent.parent / "notebooks"


class AgentState(TypedDict, total=False):
    agent: str
    case: dict[str, Any]  # the work item
    prior_findings: dict[str, Any] | None  # verdict handed over by an earlier agent
    evidence: dict[str, Any]  # raw data from (mock) Datadog
    degraded: bool  # True when we continued with partial data
    gaps: list[str]  # what we could not collect, and why
    analysis: dict[str, Any]  # output of the deterministic statistics step
    verdict: dict[str, Any]  # structured LLM output
    notebook: str  # path of the published notebook


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


def log(node: str, msg: str) -> None:
    if workflow.in_workflow():
        # workflow.logger is replay-aware: it stays quiet while the worker
        # replays history, so you only see each line once.
        workflow.logger.info(f"[{node}] {msg}")
    else:
        print(f"{datetime.now():%H:%M:%S} [{node}] {msg}", flush=True)


def attempt() -> int:
    """Temporal's attempt counter for the Activity this code runs in."""
    return activity.info().attempt if activity.in_activity() else 1


@contextlib.asynccontextmanager
async def heartbeating(every: float = 2.0):
    """Heartbeat while a long call is in flight.

    Step Functions analogy: `HeartbeatSeconds` on a Task state. If the worker
    dies, heartbeats stop, and Temporal retries the Activity on another worker
    after `heartbeat_timeout` instead of waiting for the full start-to-close
    timeout. Heartbeats are also how an Activity learns it was cancelled.
    """
    if not activity.in_activity():
        yield
        return

    async def beat() -> None:
        while True:
            activity.heartbeat()
            await asyncio.sleep(every)

    task = asyncio.create_task(beat())
    try:
        yield
    finally:
        task.cancel()


async def _maybe_stall(agent: str, node: str) -> None:
    """Make one follow-up agent slow so it exceeds the parent's time budget."""
    if os.environ.get("SLOW_AGENT") != agent:
        return
    seconds = int(os.environ.get("SLOW_AGENT_SECONDS", "300"))
    log(node, f"SLOW_AGENT: {agent} will take {seconds}s (heartbeating)")
    async with heartbeating(every=1.0):
        await asyncio.sleep(seconds)


# ---------------------------------------------------------------------------
# Investigation nodes (I/O -> Activities)
# ---------------------------------------------------------------------------


async def enrich(state: AgentState) -> dict[str, Any]:
    """Compliance agent: pull case, metrics, logs and deploys from Datadog."""
    log("enrich", f"attempt {attempt()} case={state['case']['case_id']}")
    evidence = await mock_datadog.core_signals(
        state["case"], lambda m: log("enrich", m)
    )
    log("enrich", "done: collected metrics, logs and deploy events")
    return {"evidence": evidence}


async def investigate_changes(state: AgentState) -> dict[str, Any]:
    """Change-correlation agent: what changed shortly before the incident?"""
    log("investigate", f"attempt {attempt()} agent=change_correlation")
    await _maybe_stall("change_correlation", "investigate")
    evidence = await mock_datadog.change_events(
        state["case"], lambda m: log("investigate", m)
    )
    return {"evidence": evidence}


async def investigate_capacity(state: AgentState) -> dict[str, Any]:
    """Capacity agent: is anything saturated or an upstream unhealthy?"""
    log("investigate", f"attempt {attempt()} agent=capacity")
    await _maybe_stall("capacity", "investigate")
    evidence = await mock_datadog.saturation(
        state["case"], lambda m: log("investigate", m)
    )
    return {"evidence": evidence}


# ---------------------------------------------------------------------------
# process (pure, deterministic -> runs as Workflow code)
# ---------------------------------------------------------------------------


def process(state: AgentState) -> dict[str, Any]:
    """Statistical verification: z-score each metric against its quiet period
    and line up anomalies with change events.

    This node runs *inside the workflow*, so it must be deterministic: no I/O,
    no clock, no randomness. Given the same evidence it always returns the
    same answer, which is what makes replay safe.
    """
    evidence = state.get("evidence") or {}
    anomalies = []
    for metric, series in (evidence.get("metrics") or {}).items():
        values = [p["value"] for p in series]
        quiet = values[:20]
        mean = statistics.fmean(quiet)
        sd = statistics.pstdev(quiet) or 1e-9
        peak = max(values)
        z = (peak - mean) / sd
        if z < 4:
            continue
        first = next(p["ts"] for p in series if (p["value"] - mean) / sd >= 4)
        anomalies.append(
            {
                "metric": metric,
                "baseline": round(mean, 2),
                "peak": round(peak, 2),
                "z_score": round(z, 1),
                "first_anomalous_at": first,
            }
        )

    changes = [
        {"kind": "deploy", "detail": f"{d['service']} {d['version']}", "at": d["at"]}
        for d in evidence.get("deploys", [])
    ] + list(evidence.get("changes", []))

    # Onset = first anomalous point; without metrics, fall back to when the
    # case was opened (still deterministic: it comes from the input).
    if anomalies:
        onset = min(datetime.fromisoformat(a["first_anomalous_at"]) for a in anomalies)
    else:
        onset = datetime.fromisoformat(state["case"]["opened_at"])
    correlated = []
    for c in changes:
        lead = (onset - datetime.fromisoformat(c["at"])).total_seconds() / 60
        if 0 <= lead <= 30:
            correlated.append({**c, "minutes_before_onset": round(lead, 1)})

    log(
        "process",
        f"{len(anomalies)} anomalous metric(s), {len(correlated)} change(s) "
        f"within 30 min of onset, degraded={state.get('degraded', False)}",
    )
    return {
        "analysis": {
            "anomalies": anomalies,
            "changes": changes,
            "correlated_changes": correlated,
            "logs": evidence.get("logs", []),
            "upstream_status": evidence.get("upstream_status"),
        }
    }


# ---------------------------------------------------------------------------
# llm_reasoning (real LLM call -> Activity)
# ---------------------------------------------------------------------------


CATEGORIES = """\
Categories:
- dependency_failure: an upstream or third-party service the app calls is failing.
- capacity_saturation: a resource ran out (DB connection pool, CPU, memory, threads),
  often from a load spike or batch job. No deploy needs to be involved.
- deploy_regression: a code deploy shortly before onset introduced the failure.
- config_or_flag_change: a feature-flag or configuration change caused it.
- insufficient_data: the data cannot support a conclusion. root_cause must then say
  what was ruled out or what data is missing."""


class Verdict(BaseModel):
    """Structured output we ask the model for.

    Field order matters for small models: listing the evidence first makes
    the model reason before it commits to a category.
    """

    evidence: list[str] = Field(description="2-4 specific facts from the data.")
    root_cause: str = Field(
        description="One full sentence naming the most likely root cause and the component."
    )
    category: Literal[
        "dependency_failure",
        "capacity_saturation",
        "deploy_regression",
        "config_or_flag_change",
        "insufficient_data",
    ]
    confidence: float = Field(description="Confidence from 0.0 to 1.0.")
    next_steps: list[str] = Field(
        description="2-3 concrete actions for the on-call SRE."
    )


FOCUS = {
    "compliance": "Determine the most likely root cause of this incident.",
    "change_correlation": (
        "You are a follow-up agent that checks ONE thing: did a change (deploy, "
        "feature flag, config) cause this incident? Judge only from the changes and "
        "timing in your analysis. If no change lines up with the onset, say that no "
        "change explains it, give a low confidence, and use insufficient_data."
    ),
    "capacity": (
        "You are a follow-up agent that checks ONE thing: is a saturated resource "
        "(pools, CPU) or an unhealthy upstream behind this incident? Judge only from "
        "the saturation metrics and upstream_status in your analysis. If nothing is "
        "saturated and upstreams are healthy, say so, give a low confidence, and use "
        "insufficient_data."
    ),
}


def _prompt(state: AgentState) -> list[tuple[str, str]]:
    case = state["case"]
    context: dict[str, Any] = {
        "case": {
            k: case[k] for k in ("case_id", "title", "service", "severity", "opened_at")
        },
        "analysis": state.get("analysis", {}),
    }
    # prior_findings (the compliance verdict handed over by the parent
    # workflow) is deliberately NOT put in the prompt: a 7B model just copies
    # it. It is shown next to this agent's verdict in the notebook instead.
    if state.get("degraded"):
        context["data_gaps"] = state.get("gaps", [])
    system = (
        "You are an SRE incident-triage agent. Reason only from the data provided; "
        "the error logs are usually the strongest signal. If data is missing, say so "
        "and lower your confidence. "
        + FOCUS[state["agent"]]
        + "\n\n"
        + CATEGORIES
        + "\n\n"
        "root_cause must be a full explanatory sentence in the form '<component> "
        "<failed how> because <mechanism>, causing <symptom>', using names from the "
        "data, not a category name. confidence is a number between 0.0 and 1.0."
    )
    return [("system", system), ("human", json.dumps(context, indent=2))]


async def llm_reasoning(state: AgentState) -> dict[str, Any]:
    model_name = os.environ.get("OLLAMA_MODEL", "qwen2.5:7b")
    log(
        "llm_reasoning",
        f"attempt {attempt()} agent={state['agent']} model={model_name}",
    )

    if os.environ.get("LLM_FLAKY") == "1" and random.random() < float(
        os.environ.get("LLM_FAILURE_RATE", "0.5")
    ):
        # Simulate the LLM endpoint throttling us. Plain retryable error:
        # Temporal backs off and tries again per the node's RetryPolicy.
        log("llm_reasoning", "LLM endpoint returned 429 Too Many Requests (LLM_FLAKY)")
        raise ApplicationError(
            "LLM endpoint -> 429 Too Many Requests", type="LLMRateLimited"
        )

    # max_retries-style client retries are intentionally absent: Temporal owns
    # retries, so a failed call is visible in history instead of hidden.
    model = ChatOllama(
        model=model_name,
        base_url=os.environ.get("OLLAMA_HOST", "http://localhost:11434"),
        temperature=0,
    ).with_structured_output(Verdict)

    async with heartbeating():
        delay = float(os.environ.get("DEMO_LLM_DELAY_SECONDS", "0"))
        if delay:
            log(
                "llm_reasoning",
                f"holding {delay:.0f}s before calling the model. Kill the worker now!",
            )
            await asyncio.sleep(delay)
        log("llm_reasoning", "calling the model...")
        verdict: Verdict = await model.ainvoke(_prompt(state))

    out = verdict.model_dump()
    if out["confidence"] > 1:  # small models sometimes answer in percent
        out["confidence"] = round(out["confidence"] / 100, 2)
    log(
        "llm_reasoning",
        f"verdict: {out['category']} (confidence {out['confidence']:.2f}) - {out['root_cause']}",
    )
    return {"verdict": out}


# ---------------------------------------------------------------------------
# write_notebook (side effect -> Activity, idempotent)
# ---------------------------------------------------------------------------


def _render(state: AgentState, workflow_id: str) -> str:
    case, v, a = state["case"], state["verdict"], state.get("analysis", {})
    lines = [
        f"# {state['agent']} agent: {case['title']}",
        "",
        f"- **Case:** {case['case_id']} ({case['severity']}, {case['service']})",
        f"- **Opened:** {case['opened_at']}",
        f"- **Workflow ID:** `{workflow_id}`",
        f"- **degraded:** {state.get('degraded', False)}",
        "",
        "## Verdict",
        "",
        f"**{v['category']}** (confidence {v['confidence']:.2f})",
        "",
        v["root_cause"],
        "",
        "## Supporting evidence",
        "",
        *[f"- {e}" for e in v["evidence"]],
        "",
        "## Next steps",
        "",
        *[f"- {s}" for s in v["next_steps"]],
        "",
    ]
    if state.get("prior_findings"):
        p = state["prior_findings"]
        if p:
            lines += [
                "## Compliance agent's verdict (handed over by the parent workflow)",
                "",
                f"**{p['category']}**: {p['root_cause']}",
                "",
            ]
    lines += [
        "## Statistical verification",
        "",
    ]
    if a.get("anomalies"):
        lines += [
            "| metric | baseline | peak | z | first anomalous |",
            "|---|---|---|---|---|",
        ]
        lines += [
            f"| {x['metric']} | {x['baseline']} | {x['peak']} | {x['z_score']} | {x['first_anomalous_at']} |"
            for x in a["anomalies"]
        ]
    else:
        lines.append("No anomalous metrics (or no metrics collected).")
    lines += ["", "## Coverage", ""]
    if state.get("degraded"):
        lines += ["Ran with **partial data**. Missing:", ""]
        lines += [f"- {g}" for g in state.get("gaps", [])]
    else:
        lines.append("All data sources collected.")
    return "\n".join(lines) + "\n"


async def write_notebook(state: AgentState) -> dict[str, Any]:
    """Publish findings. Stands in for Datadog's create-notebook API.

    Idempotency key = Workflow ID (stable across retries *and* across worker
    crashes), never the Run ID. With the real API you would search for a
    notebook tagged with this ID before creating one.
    """
    info = activity.info()
    log("write_notebook", f"attempt {info.attempt} workflow_id={info.workflow_id}")
    NOTEBOOK_DIR.mkdir(exist_ok=True)
    path = NOTEBOOK_DIR / f"{info.workflow_id}.md"
    if path.exists():
        log("write_notebook", f"{path.name} already exists, skipping")
    else:
        tmp = path.with_suffix(".tmp")
        tmp.write_text(_render(state, info.workflow_id))
        tmp.replace(path)
        log("write_notebook", f"created notebooks/{path.name}")

    if os.environ.get("NOTEBOOK_FAIL_AFTER_WRITE") == "1" and info.attempt == 1:
        log("write_notebook", "simulating a timeout AFTER the notebook was created")
        raise ApplicationError("Timed out waiting for Datadog to confirm the notebook")

    return {"notebook": f"notebooks/{path.name}"}
