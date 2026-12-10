# Demo controls. Run `make` to list targets.
#
#   make up                          # dev server in the background, uv sync, Ollama check
#   make worker                      # terminal 1 (foreground, so you can Ctrl+C it)
#   make case ID=1001                # terminal 2
#   make down
#
# Arguments are make variables: `make case ID=1001 INCIDENT=auth`.
# Worker knobs work the same way: `make worker DATADOG_MODE=down`.

OLLAMA_MODEL ?= qwen2.5:7b
SERVER := scripts/dev-server.sh

.DEFAULT_GOAL := help
.PHONY: help up down server-start server-stop server-restart server-status \
        server-logs ui check-ollama worker case followups baseline memo start \
        clean reset require-id

help: ## List targets
	@echo "Usage: make <target> [VAR=value ...]"
	@echo
	@grep -E '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*## "}; {printf "  %-16s %s\n", $$1, $$2}'

# --- Temporal dev server ----------------------------------------------------

server-start: ## Start the Temporal dev server in the background (UI on :8233)
	@$(SERVER) start

server-stop: ## Stop the background dev server (history is kept in .temporal/)
	@$(SERVER) stop

server-restart: server-stop server-start ## Restart the dev server, keeping history

server-status: ## Is the dev server running and healthy?
	@$(SERVER) status

server-logs: ## Follow the dev server log
	tail -f .temporal/server.log

ui: ## Open the Temporal UI
	open http://localhost:8233

# --- Demo -------------------------------------------------------------------

check-ollama: ## Check that Ollama is up and the model is pulled
	@ollama list >/dev/null 2>&1 || { echo "Ollama isn't running. Start the Ollama app or run: ollama serve"; exit 1; }
	@ollama list | awk '{print $$1}' | grep -qx "$(OLLAMA_MODEL)" || { echo "Model $(OLLAMA_MODEL) not pulled. Run: ollama pull $(OLLAMA_MODEL)"; exit 1; }
	@echo "Ollama OK ($(OLLAMA_MODEL))"

up: server-start check-ollama ## Server in the background, dependencies installed, Ollama checked
	uv sync --quiet

down: server-stop ## Stop the dev server

worker: ## Run the worker in the foreground. Knobs as vars: make worker DATADOG_MODE=down
	uv run worker.py

case: require-id ## Compliance agent only: make case ID=1001 [INCIDENT=checkout]
	uv run starter.py --case $(ID) --incident $(or $(INCIDENT),checkout)

followups: require-id ## Plus 2 parallel follow-ups: make followups ID=6001 [INCIDENT=payments] [BUDGET=60]
	uv run starter.py --case $(ID) --incident $(or $(INCIDENT),payments) --followups --budget $(or $(BUDGET),60)

baseline: require-id ## Whole graph in one activity: make baseline ID=2001 [INCIDENT=checkout]
	uv run starter.py --case $(ID) --incident $(or $(INCIDENT),checkout) --baseline

memo: ## Show a workflow's memo and history: make memo WF=case-1001-compliance
	@test -n "$(WF)" || { echo "Set WF, e.g.: make memo WF=case-1001-compliance"; exit 1; }
	uv run show_memo.py $(WF)

start: ## Pass arbitrary arguments to starter.py: make start ARGS="--case 1 --no-wait"
	uv run starter.py $(ARGS)

clean: ## Delete the notebooks the agents wrote
	rm -f notebooks/*.md

reset: server-stop clean ## Clean slate: stop server, delete history and notebooks, start again
	@$(SERVER) wipe
	@$(SERVER) start

require-id:
	@test -n "$(ID)" || { echo "Set ID to a fresh case number, e.g.: make $(MAKECMDGOALS) ID=1001"; exit 1; }
