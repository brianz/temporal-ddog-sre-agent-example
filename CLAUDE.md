# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A generic demo for a fictional company, Acme: an AI incident-triage pipeline (LangGraph agents) running on Temporal through the `temporalio-langgraph` plugin (`from temporalio.langgraph import LangGraphPlugin, graph`). It contrasts that with Acme's current design, where one activity runs the whole graph (the "baseline"). `README.md` is the demo script (scenarios a–f with commands, expected log output and talking points). Keep it in sync with any behavior change. `instructions.md` holds the original requirements.

## Commands

Python 3.14, managed by uv (direnv activates `.venv`). Needs a local Ollama with `qwen2.5:7b` pulled (or set `OLLAMA_MODEL` / `OLLAMA_HOST`).

```bash
uv sync
temporal server start-dev                  # UI: http://localhost:8233
uv run worker.py                           # failure knobs are env vars on the WORKER
uv run starter.py --case 1001              # compliance agent only
uv run starter.py --case 1002 --followups --budget 30   # + 2 parallel follow-up children
uv run starter.py --case 1003 --baseline   # whole graph in one activity
uv run starter.py --case 1004 --incident auth --no-wait # incidents: checkout|payments|auth
```

The `Makefile` wraps these: `make up` / `make down` run the dev server in the background via `scripts/dev-server.sh` (PID, log and SQLite history in `.temporal/`), `make worker KNOB=val ...` (command-line make vars are exported to the worker), `make case|followups|baseline ID=<id> [INCIDENT=...] [BUDGET=...]`, `make memo WF=<wf-id>`, `make reset` (stop server, wipe history, delete notebooks, start again). Run `make` for the list. Keep the Makefile compatible with macOS's GNU Make 3.81 (no `.ONESHELL`); put multi-line shell logic in `scripts/`.

There are no tests or linters. Verify a change by running the matching README scenario end to end against a dev server and reading the worker log.

- Workflow IDs are `case-<id>` (baseline: `baseline-case-<id>`) with REJECT_DUPLICATE. Use a fresh case number for every run.
- Knobs (read by the worker, so restart it to change them): `DATADOG_MODE=flaky|down`, `DATADOG_FAIL_TIMES`, `LLM_FLAKY=1`, `LLM_FAILURE_RATE`, `DEMO_LLM_DELAY_SECONDS` (window to kill the worker mid-LLM), `NOTEBOOK_FAIL_AFTER_WRITE=1`, `SLOW_AGENT=<agent>`, `SLOW_AGENT_SECONDS`, `VERBOSE=1` (show SDK activity tracebacks).
- When backgrounding the worker from a script, set `PYTHONUNBUFFERED=1` or the log stays empty.
- The worker doesn't hot-reload. Restart it after code changes. Changing workflow-side code (`workflows.py`, `process`, graph shape, error handler) can break replay of in-flight runs, so start fresh cases.
- Agents write `notebooks/<workflow_id>.md` (gitignored). Clear them with `rm notebooks/*.md` before a demo.

## Architecture

**Graph → activities.** `acme_triage/graphs.py::build_agent_graph(agent)` builds a linear StateGraph per agent (`compliance`, `change_correlation`, `capacity`): first node (`enrich` or `investigate`) → `process` → `llm_reasoning` → `write_notebook`. Every node declares `execute_in` in its metadata. `worker.py` registers all graphs with `LangGraphPlugin`, which turns each activity node into a Temporal Activity named `<graph>.<node>` (e.g. `compliance.llm_reasoning`).

**Node metadata is the retry/timeout contract.** `start_to_close_timeout`, `heartbeat_timeout`, `retry_policy` (Temporal `RetryPolicy`) and `summary` in node metadata pass through to `execute_activity`. The plugin rejects LangGraph's own `retry_policy`, so never use it.

**What runs where.**
- `process` has `execute_in="workflow"`. It must stay deterministic: no I/O, clock, randomness or env reads.
- `continue_degraded` (set via `set_node_defaults(error_handler=...)`) also runs in the workflow. When an investigation node exhausts retries or hits a non-retryable error, it routes to `process` with `degraded=True` and a `gaps` entry. It must re-raise cancellation (`is_cancelled_exception`) and errors from other nodes.
- Activity nodes in `nodes.py` (`enrich`, `investigate_*`, `llm_reasoning`, `write_notebook`) do all I/O. They log via `log(node, msg)` (`workflow.logger` in workflows, timestamped print in activities) and wrap long work in `heartbeating()` so a killed worker is detected within the 10s heartbeat timeout.

**Workflows** (`acme_triage/workflows.py`):
- `CaseAgentWorkflow` runs one agent with `graph(name).compile().ainvoke(...)`.
- `TriageWorkflow` is the parent. It runs compliance as a child, then optionally fans out follow-up children (IDs `<parent>-<agent>`, given the compliance verdict as `prior_findings`). It fans in with `workflow.wait(handles, timeout=budget)` and cancels over-budget children, recording them as `timed_out`.

**Memos.** `CaseAgentWorkflow` runs the graph with `astream(stream_mode=["updates", "values"])` rather than `ainvoke` so it can `upsert_memo` an audit entry (`audit_seq/step/outcome`) after each node. Error-handler updates arrive under LangGraph's `__default_error_handler__` node name; `_outcome` relabels them with the failed node. The starter sets the initial memo, and `TriageWorkflow` copies it to children. `show_memo.py <wf-id>` decodes the memo plus its `WorkflowPropertiesModified` history.

**Baseline** (`acme_triage/baseline.py`): `BaselineWorkflow` → one `invoke_agent` activity that calls `build_agent_graph(...)` and runs it with plain LangGraph. It must build a **fresh** graph: the plugin mutates the registered StateGraph's nodes in place.

**Sandbox imports.** Workflow modules import activity-side code inside `workflow.unsafe.imports_passed_through()`. The plugin already passes through langchain/langgraph/langsmith. Follow the same pattern for new imports.

**Idempotency.** `write_notebook` keys on the Workflow ID and skips if the file exists (write to tmp, then rename). The starter's REJECT_DUPLICATE models Acme's listener dedupe.

**Mock Datadog** (`acme_triage/mock_datadog.py`): three canned incidents, seeded per case ID so data is deterministic. Failure modes come from env vars: 503 `DatadogUnavailable` (retryable) and 403 `DatadogAuthError` (`non_retryable=True`).

**LLM.** Ollama via `ChatOllama(...).with_structured_output(Verdict)`, the only LLM call site (`nodes.py::llm_reasoning`). Prompts and category definitions were tuned for the 7B model. Follow-up prompts deliberately leave out `prior_findings` because the model copied it. Re-check all three incidents after prompt edits.

**Worker shutdown.** `worker.py` handles SIGINT/SIGTERM explicitly and silences known-harmless LangChain/eviction noise (warnings filter, `sys.unraisablehook` during shutdown only). This keeps Ctrl+C clean in the live demo, so don't remove it.

## Repo conventions

- Commit each verified milestone.
- This repo is shared publicly. Keep it generic ("Acme"): no real customer names, product names or internal component names in code, docs or commit messages.
- Local-only notes (e.g. meeting transcripts) are excluded in `.git/info/exclude`, not `.gitignore`, so the file names themselves never get committed.
