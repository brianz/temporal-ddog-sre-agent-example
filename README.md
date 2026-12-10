# Incident triage on Temporal + LangGraph (demo)

A small, fully local version of an AI incident-triage pipeline at a fictional company,
Acme. The agent is rebuilt on **Temporal's LangGraph plugin** and compared side by side
with Acme's current design. The LLM calls are real (local Ollama). Datadog is mocked.

| Acme's current system | This demo |
|---|---|
| Event bus + listener service | `starter.py` (one workflow per case, ID `case-<id>`, reject-duplicate) |
| `ProcessCaseWorkflow` → `invoke_agent` → gRPC → remote agent service | `BaselineWorkflow` → `invoke_agent` (runs the whole graph in one Activity) |
| LangGraph "Compliance" agent | `compliance` graph: `enrich → process → llm_reasoning → write_notebook` |
| Datadog REST API | `acme_triage/mock_datadog.py` (deterministic data, injectable 503/403) |
| Hosted LLM (e.g. Azure OpenAI, Bedrock) | Ollama `qwen2.5:7b` through `langchain-ollama` |
| Datadog notebook | `notebooks/<workflow_id>.md` |
| Chaining agents a→b→c through the event bus | `TriageWorkflow` runs agents as **child workflows**, follow-ups in parallel |

## The two designs

**Current (baseline).** Temporal sees one step. A crash anywhere restarts the whole graph.

```
starter ──► BaselineWorkflow ──► [ invoke_agent: enrich → process → llm → notebook ]
                                   one Activity; Temporal can't see inside it
```

**Proposed (plugin).** Each graph node is its own step, with its own retries, timeouts
and recorded result.

```
starter ──► TriageWorkflow (case-1001)
              ├─► CaseAgentWorkflow  case-1001-compliance
              │     enrich ──► process ──► llm_reasoning ──► write_notebook
              │    (Activity) (workflow)    (Activity)        (Activity)
              └─► in parallel, within a time budget:
                    CaseAgentWorkflow case-1001-change_correlation
                    CaseAgentWorkflow case-1001-capacity
```

The graph code is plain LangGraph (`acme_triage/graphs.py`). The only Temporal-specific
part is the node metadata:

```python
g.add_node("llm_reasoning", llm_reasoning, metadata={
    "execute_in": "activity",                      # or "workflow" for pure logic
    "start_to_close_timeout": timedelta(minutes=3),
    "heartbeat_timeout": timedelta(seconds=10),
    "retry_policy": RetryPolicy(maximum_attempts=6, initial_interval=timedelta(seconds=2)),
})
```

## Setup

You need:
- the Temporal CLI (`brew install temporal`)
- `uv`
- Ollama with the model pulled (`ollama pull qwen2.5:7b`)
The `Makefile` runs the dev server in the background, so you need two terminals:

```bash
make up                          # dev server in the background, uv sync, Ollama check
make worker                      # terminal 1. Knobs as variables: make worker DATADOG_MODE=down
make case ID=1001                # terminal 2. Also: make followups ID=6001, make baseline ID=2001
make reset                       # restart the server with empty history and delete notebooks
make down                        # stop the server
```

Run `make` to list every target and its variables (`INCIDENT`, `BUDGET`, ...). The server's PID, log and history (`acme-triage.sql`) live in `.temporal/`, and `make server-logs` follows the log. History survives `make down` / `make up`; only `make reset` wipes it.

Without make, run the same thing by hand in three terminals:

```bash
uv sync                          # Python 3.14 venv in .venv (direnv activates it too)
temporal server start-dev        # terminal 1. UI: http://localhost:8233
uv run worker.py                 # terminal 2. Restart it to change knobs
uv run starter.py --case 1001    # terminal 3
```

- **Knobs** are environment variables on the **worker** (see [Knobs](#knobs)). To change one, stop the worker with Ctrl+C and start it again with the new variable set. `make worker KNOB=value` and `KNOB=value uv run worker.py` are equivalent.
- **Case IDs** can't be reused; that's the dedupe in scenario e. Use a new case number for each run.
- **To start over,** run `make reset`. Without make, restart `temporal server start-dev` (it keeps everything in memory) and run `rm notebooks/*.md`.
- **Incidents:** `--incident checkout|payments|auth` picks one of three mock incidents. Their root causes are a bad deploy, connection-pool exhaustion, and a failing upstream identity provider (IdP).

## Demo script

### a. Happy path: every node is visible

```bash
uv run worker.py
uv run starter.py --case 1001
```

Worker output:

```
[workflow] compliance agent starting
[enrich] attempt 1 case=1001
[enrich] GET /api/v2/cases/1001
...
[process] 2 anomalous metric(s), 1 change(s) within 30 min of onset, degraded=False
[llm_reasoning] attempt 1 agent=compliance model=qwen2.5:7b
[llm_reasoning] verdict: deploy_regression (confidence 0.95) - checkout-api v2.31.0 introduced a NullPointerException ...
[write_notebook] created notebooks/case-1001-compliance.md
```

In the UI, open `case-1001`, then its child `case-1001-compliance`:
- The parent shows the child workflow as a single step.
- The child shows three Activities, `compliance.enrich`, `compliance.llm_reasoning` and `compliance.write_notebook`, each with a summary, its inputs and its output. Click `llm_reasoning` to see the LLM's structured verdict saved in history.
- `process` doesn't appear as an Activity. It's pure Python that runs inside the workflow (z-scores and change correlation), so there's nothing to retry.

Then open `notebooks/case-1001-compliance.md`.

> Talking point: their current UI shows one green box per case. This shows every step,
> its timing, retries and outputs, from the LangGraph code they already have.

### b. Crash mid-LLM: resume, don't restart

`DEMO_LLM_DELAY_SECONDS` waits before the model call, which gives you time to kill the worker.

**Proposed design:**

```bash
DEMO_LLM_DELAY_SECONDS=10 uv run worker.py
uv run starter.py --case 2001
# when the worker prints "Kill the worker now!", press Ctrl+C in the worker terminal
uv run worker.py                 # restart (no delay needed)
```

After the restart, `enrich` does **not** run again. The run picks up at the step that was in flight:

```
Worker polling task queue 'acme-triage'. Knobs: none (happy path)
[llm_reasoning] attempt 2 agent=compliance model=qwen2.5:7b
[llm_reasoning] calling the model...
[write_notebook] attempt 1 workflow_id=case-2001-compliance
```

**Baseline (their current design), same test:**

```bash
DEMO_LLM_DELAY_SECONDS=10 uv run worker.py
uv run starter.py --case 2001 --baseline
# Ctrl+C at "Kill the worker now!", then restart
uv run worker.py
```

Everything runs again from the top:

```
[invoke_agent] attempt 2: running the WHOLE compliance graph in-process (like a remote agent service)
[enrich] attempt 2 case=2001
[enrich] GET /api/v2/cases/2001
...
[llm_reasoning] attempt 2 agent=compliance model=qwen2.5:7b
```

In the UI, `baseline-case-2001` has a single `invoke_agent` Activity.

> Talking point: with a real LLM, a rerun pays for the calls twice and can reach a
> *different* verdict, because LLM output isn't deterministic. With the plugin, the
> verdict is recorded once.

Ctrl+C shuts the worker down gracefully, so Temporal retries right away. `kill -9` is a
harder crash. Then Temporal finds out when heartbeats stop and retries after the 10s
`heartbeat_timeout`. Both cases resume at `llm_reasoning`.

### c. Transient Datadog failure: visible retries

```bash
DATADOG_MODE=flaky DATADOG_FAIL_TIMES=2 uv run worker.py
uv run starter.py --case 3001 --incident payments
```

```
[enrich] attempt 1 case=3001
[enrich]   -> Datadog /api/v2/cases/3001 -> 503 Service Unavailable (Temporal will retry)
[enrich] attempt 2 case=3001
[enrich]   -> Datadog /api/v2/cases/3001 -> 503 Service Unavailable (Temporal will retry)
[enrich] attempt 3 case=3001
...
[enrich] done: collected metrics, logs and deploy events
```

The retries back off exponentially (1s, then 2s), capped at 5 attempts by the node's
`RetryPolicy`. In the UI, the pending `compliance.enrich` Activity shows its attempt count
and last failure while it retries.

> Talking point: no retry loop in their code; the policy is declared on the node.

### d. Permanent Datadog failure: continue degraded

```bash
DATADOG_MODE=down uv run worker.py
uv run starter.py --case 4001 --incident auth
```

```
[enrich]   -> Datadog /api/v2/cases/4001 -> 403 Forbidden (invalid API key) (NOT retryable, giving up)
[enrich] giving up after retries, continuing degraded: DatadogAuthError: ... 403 Forbidden
[process] 0 anomalous metric(s), 0 change(s) within 30 min of onset, degraded=True
[llm_reasoning] verdict: insufficient_data ...
```

- The 403 is raised as a **non-retryable** error, so Temporal stops after one attempt.
- LangGraph's error handler (`continue_degraded` in `graphs.py`) catches it in the workflow and continues on the best data available. That's their existing soft-failure rule.
- The workflow completes, and the notebook's Coverage section records what was missing (`degraded: True`).

> Talking point: their "best available data" rule stays the same. The difference is
> that it now applies only after a *bounded* number of retries for transient errors, and
> skips retries entirely for permanent ones.

### e. Duplicate case: rejected

```bash
uv run starter.py --case 1001      # 1001 already ran in scenario a
```

```
[listener] DUPLICATE: workflow 'case-1001' already exists, rejected. Checkpoint can advance.
```

This is the same Workflow-ID dedupe their listener already does. It's kept as is.

### f. Parallel follow-up agents within a time budget

```bash
uv run worker.py
uv run starter.py --case 6001 --incident payments --followups --budget 60
```

After compliance finishes, the parent starts `change_correlation` and `capacity` at the
same time, as child workflows. It hands each one the compliance verdict directly, with
no round trip through the event bus. Then it collects both results:

```
[workflow] fan-out: change_correlation, capacity (budget 60s)
[investigate] attempt 1 agent=change_correlation
[investigate] attempt 1 agent=capacity
...
[workflow] fan-in: change_correlation=completed, capacity=completed
```

**Enforcing the budget:**

```bash
SLOW_AGENT=capacity uv run worker.py
uv run starter.py --case 6002 --incident payments --followups --budget 30
```

```
[investigate] SLOW_AGENT: capacity will take 300s (heartbeating)
...
[workflow] capacity over budget, cancelling
[workflow] fan-in: change_correlation=completed, capacity=timed_out
```

`temporal workflow list` shows `case-6002-capacity` as **Canceled**, and the parent
still **Completed** with the partial results. The budget is a durable timer
(`workflow.wait(..., timeout=...)` in `workflows.py`), so it holds even if a worker
crashes partway through. That answers the question "how is time allotment done, and
how is the work collected?"

### Bonus: flaky LLM and idempotent notebook

```bash
LLM_FLAKY=1 NOTEBOOK_FAIL_AFTER_WRITE=1 uv run worker.py
uv run starter.py --case 5001
```

```
[llm_reasoning] LLM endpoint returned 429 Too Many Requests (LLM_FLAKY)
[llm_reasoning] attempt 2 agent=compliance model=qwen2.5:7b
...
[write_notebook] created notebooks/case-5001-compliance.md
[write_notebook] simulating a timeout AFTER the notebook was created
[write_notebook] attempt 2 workflow_id=case-5001-compliance
[write_notebook] case-5001-compliance.md already exists, skipping
```

The notebook guard is keyed on the **Workflow ID**, which stays the same across retries
and crashes. So a retry finds the notebook it already made instead of creating a second
one. That's their "no duplicate reports" requirement, now handled by an ordinary
idempotent Activity.

### Bonus: memos, a per-step audit trail on the workflow

A **memo** is a small set of key/values stored with a workflow execution. It shows up
in the UI and in `temporal workflow describe`, but isn't indexed, so you can't
filter on it (that's what search attributes are for). The demo uses memos in three places:

- **Set at start:** `starter.py` passes `memo={source, incident, service, severity}` to `start_workflow`.
- **Read and passed down:** `TriageWorkflow` reads its memo with `workflow.memo()`, gives a copy
  to each child (`execute_child_workflow(..., memo=...)`), and upserts `phase` as it progresses.
- **Upserted per step:** `CaseAgentWorkflow` streams the graph (`astream`) and calls
  `workflow.upsert_memo({"audit_seq", "audit_step", "audit_outcome"})` as each node finishes.

```bash
uv run starter.py --case 7001 --incident auth
uv run show_memo.py case-7001-compliance        # or: make memo WF=case-7001-compliance
```

```
Memo on case-7001-compliance (status COMPLETED):
  agent              'compliance'
  audit_outcome      'notebooks/case-7001-compliance.md'
  audit_seq          4
  audit_step         'write_notebook'
  ...
Memo changes in history (WorkflowPropertiesModified events):
  event  11: {'audit_seq': 1, 'audit_step': 'enrich', 'audit_outcome': 'evidence collected'}
  event  12: {'audit_seq': 2, 'audit_step': 'process', 'audit_outcome': '2 anomalies, 1 correlated changes'}
  event  19: {'audit_seq': 3, 'audit_step': 'llm_reasoning', 'audit_outcome': 'deploy_regression (confidence 0.95)'}
  event  26: {'audit_seq': 4, 'audit_step': 'write_notebook', 'audit_outcome': 'notebooks/case-7001-compliance.md'}
  event  27: {'verdict_category': 'deploy_regression', 'degraded': False, 'confidence': 0.95}
```

Things to point out:
- **Upsert merges by key.** The memo holds only the *latest* `audit_*` values. Each upsert is
  also a `WorkflowPropertiesModified` event, so history keeps the whole trail. Setting a key to
  `None` deletes it.
- **Activities don't have memos.** Only workflow executions do. The closest thing on an activity is
  its `summary` (set here from node metadata). An activity also can't call `upsert_memo`: it's a
  workflow API. The pattern is for the activity to return its result and the workflow to record it,
  which is what the per-step audit does.
- **It's deterministic and replay-safe.** `upsert_memo` is a workflow command. After a crash mid-LLM,
  replay re-issues upserts #1 and #2 and matches them to the recorded events, and the next new
  entry is #3. Adding or removing `upsert_memo` calls changes the workflow's commands, though, so
  ship that change with [versioning](https://docs.temporal.io/develop/python/versioning) when runs are in flight.
- **Baseline contrast:** `baseline-case-<id>` gets a single audit entry (`invoke_agent`), written at
  the end, because the workflow never sees the steps inside the activity.

## Knobs

Set these on the worker:

| Variable | Effect |
|---|---|
| `DATADOG_MODE=ok\|flaky\|down` | `flaky`: the first N enrich attempts get a 503. `down`: a non-retryable 403 |
| `DATADOG_FAIL_TIMES=2` | N for `flaky`. Set it to 5 or more to exhaust retries and continue degraded |
| `LLM_FLAKY=1`, `LLM_FAILURE_RATE=0.5` | Simulated 429 before the LLM call, at the given probability |
| `DEMO_LLM_DELAY_SECONDS=10` | Hold before the model call so you can kill the worker |
| `NOTEBOOK_FAIL_AFTER_WRITE=1` | First notebook attempt writes the file, then fails |
| `SLOW_AGENT=capacity\|change_correlation`, `SLOW_AGENT_SECONDS=300` | Make one follow-up blow its budget |
| `OLLAMA_MODEL=qwen2.5:7b`, `OLLAMA_HOST` | Model choice |
| `VERBOSE=1` | Show the SDK's full traceback for each failed attempt |

## Layout

```
worker.py               worker process: registers graphs with LangGraphPlugin
starter.py              the "event-bus listener"
show_memo.py            print a workflow's memo and its change history
acme_triage/graphs.py     LangGraph graphs + per-node execute_in / retries / timeouts
acme_triage/nodes.py      node functions (Datadog calls, statistics, LLM, notebook)
acme_triage/workflows.py  TriageWorkflow (parent) and CaseAgentWorkflow (child)
acme_triage/baseline.py   the current design: one Activity runs the whole graph
acme_triage/mock_datadog.py
acme_triage/models.py     workflow inputs/outputs
```

## Notes

- **Plugin version.** The plugin is `temporalio-langgraph` 1.0.0 (Nov 17, 2026), imported as `temporalio.langgraph`. Older material uses `temporalio[langgraph]` and `temporalio.contrib.langgraph`; the current docs and samples use the standalone package. PyPI lists it as Generally Available.
- **Other LLM providers.** To use a different provider, change the one `ChatOllama(...)` line in `nodes.py`, for example to `AzureChatOpenAI`, `ChatBedrockConverse` or `ChatAnthropic`. Nothing else changes. Leave the client's own retries off, so Temporal owns retries.
- **Model quality.** A 7B local model sometimes mislabels a follow-up agent's verdict. The Temporal behavior is the point of the demo, not the model. Set `OLLAMA_MODEL` to a larger model for better verdicts.
- **What Temporal needs from the graph:**
  - Routing (edges, and the error handler) runs in workflow code, so it must be deterministic.
  - Anything that does I/O must be an `"activity"` node.
  - Changing the graph's shape while runs are in flight needs versioning, or simply draining those runs first; runs here take seconds.
