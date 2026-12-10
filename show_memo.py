"""Print a workflow's memo, and every memo change recorded in its history.

    uv run show_memo.py case-1001-compliance
    uv run show_memo.py case-1001            # the parent's memo

The memo only holds the latest value per key. Each workflow.upsert_memo()
call is also a WorkflowPropertiesModified event in history, so the full
sequence of changes is still there; this prints both.
"""

import asyncio
import os
import sys

from temporalio.api.enums.v1 import EventType
from temporalio.client import Client


async def main(wf_id: str) -> None:
    client = await Client.connect(os.environ.get("TEMPORAL_ADDRESS", "localhost:7233"))
    handle = client.get_workflow_handle(wf_id)
    convert = client.data_converter.payload_converter.from_payload

    desc = await handle.describe()
    print(f"Memo on {wf_id} (status {desc.status.name}):")
    for key, value in sorted((await desc.memo()).items()):
        print(f"  {key:18} {value!r}")

    print("\nMemo changes in history (WorkflowPropertiesModified events):")
    async for event in handle.fetch_history_events():
        if event.event_type != EventType.EVENT_TYPE_WORKFLOW_PROPERTIES_MODIFIED:
            continue
        fields = event.workflow_properties_modified_event_attributes.upserted_memo.fields
        changes = {k: convert(v) for k, v in fields.items()}
        print(f"  event {event.event_id:>3}: {changes}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    asyncio.run(main(sys.argv[1]))
