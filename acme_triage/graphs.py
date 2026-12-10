"""The agent graphs. This is the code Acme already has (LangGraph),
plus one thing: every node says where it runs.

    execute_in="activity"  -> the node becomes a Temporal Activity: its own
                              retries, timeouts and heartbeats, and its result
                              is recorded in workflow history. Use for I/O.
    execute_in="workflow"  -> the node runs inline in workflow code. Use for
                              pure, deterministic logic.

Step Functions analogy: each "activity" node is a Task state with its own
`Retry` / `TimeoutSeconds` / `HeartbeatSeconds`; "workflow" nodes are like
Pass/Choice states, cheap logic between tasks.

Retries and timeouts go in node *metadata* as Temporal options. LangGraph's
own `retry_policy=` is refused by the plugin, so retries live in one place.
"""

from __future__ import annotations

from datetime import timedelta

from langgraph.errors import NodeError
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command
from temporalio.common import RetryPolicy
from temporalio.exceptions import is_cancelled_exception

from acme_triage.nodes import (
    AgentState,
    enrich,
    investigate_capacity,
    investigate_changes,
    llm_reasoning,
    log,
    process,
    write_notebook,
)

# agent name -> (first node name, first node function)
AGENTS = {
    "compliance": ("enrich", enrich),
    "change_correlation": ("investigate", investigate_changes),
    "capacity": ("investigate", investigate_capacity),
}

INVESTIGATION_NODES = {"enrich", "investigate"}


def continue_degraded(state: AgentState, error: NodeError) -> Command:
    """Soft-failure policy: if data collection fails *after Temporal has used
    up its retries*, keep going with the best available data.

    LangGraph calls this for any node that raises. It runs in the workflow
    (so it must be deterministic). For any other node, or for cancellation,
    re-raise so the failure stays a failure.
    """
    if is_cancelled_exception(error.error) or error.node not in INVESTIGATION_NODES:
        raise error.error
    # In the plugin variant error.error is a Temporal ActivityError whose
    # cause is the ApplicationError the node raised.
    cause = getattr(error.error, "cause", None) or error.error
    log(error.node, f"giving up after retries, continuing degraded: {cause}")
    return Command(
        update={"degraded": True, "evidence": {}, "gaps": [f"{error.node}: {cause}"]},
        goto="process",
    )


def build_agent_graph(agent: str) -> StateGraph:
    first_name, first_fn = AGENTS[agent]

    g = StateGraph(AgentState)
    g.add_node(
        first_name,
        first_fn,
        metadata={
            "execute_in": "activity",
            "summary": f"{agent}: collect evidence from Datadog",
            "start_to_close_timeout": timedelta(seconds=30),
            "heartbeat_timeout": timedelta(seconds=10),
            # Capped exponential backoff: 1s, 2s, 4s, 8s. The default policy
            # retries forever; for a dependency we can live without, cap it.
            "retry_policy": RetryPolicy(
                initial_interval=timedelta(seconds=1),
                backoff_coefficient=2.0,
                maximum_attempts=5,
            ),
        },
    )
    g.add_node(
        "process",
        process,
        metadata={"execute_in": "workflow"},
    )
    g.add_node(
        "llm_reasoning",
        llm_reasoning,
        metadata={
            "execute_in": "activity",
            "summary": f"{agent}: LLM root-cause reasoning",
            "start_to_close_timeout": timedelta(minutes=3),
            # Short heartbeat timeout: if the worker dies mid-call, Temporal
            # notices within 10s and retries on whichever worker is alive.
            "heartbeat_timeout": timedelta(seconds=10),
            "retry_policy": RetryPolicy(
                initial_interval=timedelta(seconds=2),
                backoff_coefficient=2.0,
                maximum_interval=timedelta(seconds=20),
                maximum_attempts=6,
            ),
        },
    )
    g.add_node(
        "write_notebook",
        write_notebook,
        metadata={
            "execute_in": "activity",
            "summary": f"{agent}: publish Datadog notebook",
            "start_to_close_timeout": timedelta(seconds=30),
            "retry_policy": RetryPolicy(maximum_attempts=5),
        },
    )

    g.add_edge(START, first_name)
    g.add_edge(first_name, "process")
    g.add_edge("process", "llm_reasoning")
    g.add_edge("llm_reasoning", "write_notebook")
    g.add_edge("write_notebook", END)

    g.set_node_defaults(error_handler=continue_degraded)
    return g
