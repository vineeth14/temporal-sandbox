# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Temporal-based workflow engine that executes DAG-defined workflows for web scraping and data processing. Two parallel implementations exist (TypeScript and Python) — only one is needed at a time. The sample workflow logs into InvoiceHub (a mock billing app), scrapes overdue invoices, checks criticality via an LLM service, sends notification emails, and outputs CSV.

## Commands

### Infrastructure (required for both implementations)
```bash
docker compose up -d          # Start Temporal + InvoiceHub (localhost:3000 = InvoiceHub, localhost:8080 = Temporal UI)
```

### TypeScript (`workflow-engine-ts/`)
```bash
npm install                   # Install dependencies
npm start                     # Start worker (listens on task queue "workflow-engine")
npm run start.watch           # Start worker with auto-reload
npm run hello                 # Run hello-world verification workflow
npm run workflow              # Run invoice export workflow
npm test                      # Run all tests (Jest)
npm run test.watch            # Run tests in watch mode
npx jest src/activities.test.ts -t "Session"  # Run a single test suite/match
npm run build                 # TypeScript compilation
```

### Python (`workflow-engine-py/`)
```bash
python3.12 -m venv .venv && source .venv/bin/activate
pip install ".[dev]"                           # Install with dev dependencies
python -m src.run.worker                       # Start worker
python -m src.run.client --hello               # Run hello-world verification workflow
python -m src.run.client                       # Run invoice export workflow
pytest                                         # Run all tests
pytest src/test_activities.py -k "test_navigates"  # Run a single test by name
```

## Architecture

### Workflow Definition as Data (DAG)

Workflows are defined as a JSON-like graph structure, not imperative code. A `WorkflowDefinition` contains:
- **nodes**: typed processing steps (`web`, `conditional`, `sendEmail`, `output`)
- **edges**: connections between nodes, with optional `branchHandle` ("yes"/"no") for conditional routing
- **variables**: a shared `Record<string, VariableValue>` bag that flows through the entire execution

The root node is found by identifying the node with no incoming edges. Execution walks the graph linearly — each node returns a `NodeResult` with the updated variables and the next node ID (or null to end).

### Temporal Integration

- **Workflow functions** (`workflow.ts` / `workflow.py`): Pure orchestration logic registered with Temporal. Walks the DAG and dispatches each node to an activity. Cannot import non-deterministic code directly (Python uses `workflow.unsafe.imports_passed_through()`).
- **Activities** (`activities.ts` / `activities.py`): Side-effectful node executors (`executeWebNode`, `executeConditionalNode`, `executeSendEmailNode`, `executeOutputNode`). Each receives the node's data, the full variable bag, the edge list, and the current node ID. Returns a `NodeResult`.
- **Worker** (`run/worker.ts` / `run/worker.py`): Connects to Temporal (default `localhost:7233`) and registers workflows + activities on task queue `workflow-engine`.
- **Client** (`run/client.ts` / `run/client.py`): Triggers workflow execution via Temporal client. Supports `--hello` flag and `--key=value` input variables.

### Template Variable System

All string fields in node data support `{{variableName}}` mustache-style templates, resolved at execution time from the shared variable bag. `resolveTemplate` handles this — arrays join with commas, missing variables resolve to empty string.

### Utilities

- **Session** (`util/session.ts` / `util/session.py`): Simulates browser interaction using HTTP + JSDOM (TS) or HTTP + lxml (Python). Supports `navigate`, `scrape` (XPath), `scrapeAll`, and `click` (follows hrefs or form actions). In production, this would be Selenium.
- **LLM** (`util/llm.ts` / `util/llm.py`): Deterministic mocks simulating LLM API calls. `evaluateBranch` makes conditional routing decisions; `generateXPath` and `transformData` are stubs for self-healing selectors and data transformation. In production, these call real LLM APIs.

### InvoiceHub (`invoicehub/`)

Express.js mock billing app running in Docker. Serves a login page, an overdue invoices list, and invoice detail pages with hardcoded data. The workflow scrapes this app.

### Test Structure

Tests run without Temporal or Docker — they spin up a local HTTP server fixture and test activities/session/LLM utilities directly. TypeScript tests are in `src/activities.test.ts` (Jest); Python tests are in `src/test_activities.py` (pytest + pytest-asyncio).
