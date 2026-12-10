"""Worker: the long-lived process that runs workflow and activity code.

Step Functions analogy: an activity worker polling GetActivityTask, except a
Temporal worker also runs the workflow (state machine) code itself. Temporal
never runs your code; it stores history and hands out tasks.

    uv run worker.py
"""

import asyncio
import logging
import os
import signal
import sys
import warnings

from temporalio import workflow
from temporalio.client import Client
from temporalio.langgraph import LangGraphPlugin
from temporalio.worker import Worker

from acme_triage.baseline import BaselineWorkflow, invoke_agent
from acme_triage.graphs import AGENTS, build_agent_graph
from acme_triage.workflows import CaseAgentWorkflow, TriageWorkflow

TASK_QUEUE = "acme-triage"

KNOBS = [
    "DATADOG_MODE",
    "DATADOG_FAIL_TIMES",
    "LLM_FLAKY",
    "LLM_FAILURE_RATE",
    "DEMO_LLM_DELAY_SECONDS",
    "NOTEBOOK_FAIL_AFTER_WRITE",
    "SLOW_AGENT",
    "SLOW_AGENT_SECONDS",
    "OLLAMA_MODEL",
    "VERBOSE",
]


async def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S"
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)

    # The SDK logs a full traceback for every failed activity attempt. Our
    # nodes print a one-line reason instead; set VERBOSE=1 to see tracebacks.
    if os.environ.get("VERBOSE") != "1":
        logging.getLogger("temporalio.activity").setLevel(logging.ERROR)

    workflow.logger.workflow_info_on_message = False  # keep log lines short

    # LangChain leaves callback coroutines un-awaited when an activity is
    # cancelled at shutdown; harmless, but noisy on Ctrl+C.
    warnings.filterwarnings("ignore", message="coroutine .* was never awaited")

    # Register every agent graph once. The plugin turns each activity node
    # into an Activity named "<graph>.<node>", e.g. "compliance.enrich".
    plugin = LangGraphPlugin(graphs={name: build_agent_graph(name) for name in AGENTS})

    client = await Client.connect(os.environ.get("TEMPORAL_ADDRESS", "localhost:7233"))
    worker = Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[TriageWorkflow, CaseAgentWorkflow, BaselineWorkflow],
        activities=[invoke_agent],
        plugins=[plugin],
    )

    # Ctrl+C / SIGTERM -> graceful shutdown. In-flight activities are
    # cancelled and reported as failed, so Temporal retries them right away
    # on the next worker. (kill -9 skips this; then the heartbeat timeout
    # is what tells Temporal the worker is gone.)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    knobs = {k: os.environ[k] for k in KNOBS if k in os.environ}
    async with worker:
        print(
            f"Worker polling task queue '{TASK_QUEUE}'. Knobs: {knobs or 'none (happy path)'}",
            flush=True,
        )
        await stop.wait()
        print("Worker shutting down...", flush=True)
        # Shutdown evicts cached workflows; LangGraph's suspended ainvoke()
        # coroutines are then garbage-collected outside the event loop and
        # print "Exception ignored" tracebacks. Harmless (history is
        # untouched), so silence them during shutdown only.
        sys.unraisablehook = lambda _: None


if __name__ == "__main__":
    asyncio.run(main())
