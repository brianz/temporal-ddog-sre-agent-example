"""Stands in for Acme's event-bus listener.

It turns a "Datadog case" into a work item and starts one workflow per case,
using the case ID as the Workflow ID with a reject-duplicate policy, exactly
the dedupe their listener does today.

    uv run starter.py --case 1001                       # proposed design
    uv run starter.py --case 1002 --followups           # + parallel follow-ups
    uv run starter.py --case 1003 --baseline            # Acme's current design
    uv run starter.py --case 1001                       # again -> rejected
"""

import argparse
import asyncio
import json
import os
from dataclasses import asdict, is_dataclass
from datetime import UTC, datetime

from temporalio.client import Client
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError

from acme_triage.baseline import BaselineWorkflow
from acme_triage.mock_datadog import INCIDENTS
from acme_triage.models import AgentRequest, TriageRequest, WorkItem
from acme_triage.workflows import TriageWorkflow
from worker import TASK_QUEUE


def _jsonable(o):
    return asdict(o) if is_dataclass(o) else str(o)


async def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--case", required=True, help="Datadog case number, e.g. 1001")
    p.add_argument("--incident", choices=sorted(INCIDENTS), default="checkout")
    p.add_argument("--followups", action="store_true", help="also run change_correlation + capacity in parallel")
    p.add_argument("--budget", type=int, default=60, help="time budget in seconds for the follow-ups")
    p.add_argument("--baseline", action="store_true", help="run Acme's current single-activity design")
    p.add_argument("--no-wait", action="store_true", help="start and exit, like the real listener")
    args = p.parse_args()

    spec = INCIDENTS[args.incident]
    item = WorkItem(
        case_id=args.case,
        title=spec["title"],
        service=spec["service"],
        severity=spec["severity"],
        opened_at=datetime.now(UTC).replace(microsecond=0).isoformat(),
        incident=args.incident,
    )

    if args.baseline:
        wf, arg, wf_id = BaselineWorkflow.run, AgentRequest("compliance", item), f"baseline-case-{args.case}"
    else:
        followups = ["change_correlation", "capacity"] if args.followups else []
        wf, arg, wf_id = TriageWorkflow.run, TriageRequest(item, followups, args.budget), f"case-{args.case}"

    client = await Client.connect(os.environ.get("TEMPORAL_ADDRESS", "localhost:7233"))
    print(f"[listener] work item: case {item.case_id} '{item.title}'")
    try:
        handle = await client.start_workflow(
            wf,
            arg,
            id=wf_id,
            task_queue=TASK_QUEUE,
            # Like a unique Step Functions execution name: a second start
            # with the same ID is refused, even after the first one finished.
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
            # Memo: free-form metadata stored with the execution (not indexed,
            # so not queryable; that's what search attributes are for).
            memo={
                "source": "datadog-listener",
                "incident": item.title,
                "service": item.service,
                "severity": item.severity,
            },
        )
    except WorkflowAlreadyStartedError:
        print(f"[listener] DUPLICATE: workflow '{wf_id}' already exists, rejected. Checkpoint can advance.")
        return

    print(f"[listener] admitted as workflow '{wf_id}'")
    print(f"[listener] UI: http://localhost:8233/namespaces/default/workflows/{wf_id}")
    if args.no_wait:
        return
    result = await handle.result()
    print("\nResult:")
    print(json.dumps(result, indent=2, default=_jsonable))


if __name__ == "__main__":
    asyncio.run(main())
