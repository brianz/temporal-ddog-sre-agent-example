Build a small local demo that mirrors an AI incident-triage pipeline at a fictional company, Acme, rebuilt on Temporal's LangGraph plugin. It's for learning and for demoing, so keep it small, readable and fully offline.

Setup

- New folder ~/dev/acme-triage-demo, Python 3.14, uv.
- Temporal CLI dev server (`temporal server start-dev`);
- Before writing code, read the current plugin docs and samples. The package name and import path differ between sources (temporalio[langgraph] / temporalio.contrib.langgraph vs temporalio-langgraph / temporalio.langgraph). Use whatever the current docs say:
  https://docs.temporal.io/develop/python/integrations/langgraph
  https://github.com/temporalio/samples-python/tree/main/langgraph_plugin

What to build

1. A LangGraph StateGraph "compliance" agent. Give every node an explicit execute_in:
   - enrich (activity): calls a mock Datadog client. An env var picks the behavior: fail with a retryable 503 N times then succeed, or fail permanently with a non-retryable error. On permanent failure the run continues with degraded=True (best available data).
   - process (workflow): pure, deterministic reshaping of state.
   - llm_reasoning (activity): a LLM call that reasons about the Datadog incident that was opened.
     It has the possibility of failing, but adding Temporal to it makes it durable. There should be
     a flag that I can set that will make the llm_reasoning fail intermittently. It should return a
     structured verdict and confidence. I have `ollama` installed so we can use that for local inference.
   - write_notebook (activity): writes notebooks/<workflow_id>.md only if it doesn't already exist. The idempotency key is the Workflow ID, not the Run ID. If the file exists, log "already exists, skipping".
     Every activity logs a clear line such as "[enrich] attempt 2" so the terminal tells the story. Set timeouts and capped retry policies through node metadata, not LangGraph's retry_policy.
2. Workflows:
   - CaseAgentWorkflow runs one agent graph for one case.
   - TriageWorkflow is the parent. It runs compliance as a child workflow, then optionally runs two follow-up agents in parallel as children within a time budget, and collects their results.
3. starter.py, simulating the event-bus listener: starts TriageWorkflow with ID case-<case_id> and a reject-duplicate policy. Starting the same case twice must be rejected.
4. A "baseline" variant that mimics Acme's current design: one activity that runs the whole graph in-process with plain LangGraph (no plugin). It exists only to contrast crash behavior.
5. A README with a demo script for each scenario below. Verify that each one actually works:
   a. Happy path; walk through the Temporal UI event history, where each node is visible.
   b. Kill the worker during llm_reasoning and restart it: enrich does NOT re-run. Run the same test on the baseline: everything restarts from enrich.
   c. Transient Datadog failure: retries are visible, then it succeeds.
   d. Permanent Datadog failure: the workflow finishes with degraded=True in the notebook.
   e. Starting a duplicate case is rejected.
   f. Parallel follow-up agents run within a time budget and their results are fanned in.

Keep it minimal: no event bus, Postgres or real Datadog. Explain anything Temporal-specific in short code comments written for someone coming from AWS Step Functions.
