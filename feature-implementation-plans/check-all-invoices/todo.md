# Check All Invoices — TODO

## Phase 1: Pydantic Migration

Swap all dataclasses in `types.py` to Pydantic `BaseModel`. No behavioral changes — just the foundation for better validation and serialization.

- [x] Add `pydantic` to `pyproject.toml` dependencies
- [x] Convert all dataclasses in `src/types.py` to Pydantic BaseModel
  - Actions: `OpenAction`, `ClickAction`, `ScrapeAction`, `ScrapeAllAction`, `InputAction`
  - Nodes: `WebNode`, `ConditionalNode`, `SendEmailNode`, `OutputNode`
  - Node data: `WebNodeData`, `ConditionalNodeData`, `SendEmailNodeData`, `OutputNodeData`
  - Edges: `WorkflowEdge`
  - Workflow I/O: `WorkflowDefinition`, `WorkflowInput`, `NodeResult`, `WorkflowResult`
- [x] Verify all existing tests pass without modification (27/27 pass)
- [ ] Verify Temporal serialization still works (worker + client round-trip)

## Phase 2: Expand VariableValue + Template System

Add dict support to the variable type system and extend `resolve_template` with accessor syntax.

- [x] Expand `VariableValue` to include `dict[str, str]` and `list[dict[str, str]]`
- [x] Add dot access to `resolve_template`: `{{item.customerName}}`
- [x] Add index + dot access to `resolve_template`: `{{invoiceResults[0].customerName}}`
- [x] Existing template behavior unchanged — `{{variable}}` still resolves scalars and joins arrays
- [x] Tests for dot access (4 tests)
- [x] Tests for index + dot access (3 tests)
- [x] Tests that existing template behavior is unaffected (4 original tests still pass)

## Phase 3: ForEach Node + Workflow Engine Changes

Add the `ForEachNode` type and implement sub-graph walking in the workflow runner.

- [x] Add `ForEachNodeData` and `ForEachNode` to `src/types.py`
  - `iterator_variable`, `item_variable`, `index_variable`, `result_variable`
  - `collected_variables`, `sub_nodes`, `sub_edges`
  - `parallel: bool = False`
  - `on_error: Literal["fail", "continue"] = "fail"`
- [x] Update `WorkflowNode` union to include `ForEachNode`
- [x] Resolve forward reference with `ForEachNodeData.model_rebuild()`
- [x] Verify existing tests still pass (36/36 pass)
- [x] Extract `walk_subgraph` helper from the existing walk loop in `workflow.py`
  - Main `ExecuteWorkflow.run()` calls `walk_subgraph` instead of inlining the loop
  - Existing behavior unchanged
- [x] Add `ForEachNode` case to the match statement in `walk_subgraph`
  - Sequential mode: `for` loop calling `walk_subgraph` per item
  - Parallel mode: `asyncio.gather` over `walk_subgraph` calls
  - Set `activity_id=f"{node.id}--{item_value}"` on every activity call within sub-graph iterations
- [x] Implement merge logic
  - Collect each iteration's `collected_variables` into a dict
  - Append to `result_variable` as `list[dict[str, str]]`
- [x] Implement error handling
  - `on_error="fail"`: first exception propagates, workflow fails (unwraps SubgraphNodeError so Temporal can serialize it)
  - `on_error="continue"`: catch per-iteration, produce `{"error": "...", "node": "...", "item": "..."}` in result list
- [x] Configure `pydantic_data_converter` for Temporal serialization (worker, client, tests)
- [x] Tests for sequential ForEach (2 tests: results + parent variable preservation)
- [x] Tests for parallel ForEach
- [x] Tests for fail-fast error handling
- [x] Tests for continue error handling with error dicts
- [ ] Tests that activity IDs encode iteration context (deferred — verifiable via Temporal UI)

All 41 tests pass (36 activity + 5 workflow).

## Phase 4: Output Node Changes

Add structured source support to the output node alongside the existing parallel arrays mode.

- [x] Add optional fields to `OutputNodeData`:
  - `source_variable: str | None = None` — the list-of-dicts variable
  - `field_mapping: dict[str, str] | None = None` — column name -> dict field name
- [x] Update `execute_output_node` to handle structured source
  - If `source_variable` is set: iterate the list of dicts, pull fields via `field_mapping`
  - If `row_variables` is set: existing parallel arrays behavior (unchanged)
- [x] Handle error dicts in structured source — skip rows where `"error"` key is present, or include with empty fields
- [x] Tests for structured source CSV generation
- [x] Tests for structured source with error dicts
- [x] Tests that existing parallel arrays mode still works (4 existing tests, all pass)

All 43 tests pass (36 activity + 5 workflow + 2 new output).

## Phase 5: Workflow Definition + Integration

Rewrite the invoice export DAG to use ForEach and verify end-to-end.

- [x] Restructure `INVOICE_EXPORT_WORKFLOW` in `workflow_definition.py`
  - Main graph: `login -> scrape-list -> forEach(invoiceNumbers) -> output-csv`
  - Sub-graph inside ForEach: `scrape-detail -> check-critical -> send-email`
  - Update `scrape-detail` XPaths from `//tbody/tr[1]/...` to `//tbody/tr[{{invoiceIndex}}]/...`
- [x] Update `output-csv` node to use `source_variable` + `field_mapping` instead of `row_variables`
- [x] No changes needed to `src/run/worker.py` — no new activities
- [x] No changes needed to `src/util/llm.py` — mock already reads `invoiceAmount`/`daysOverdue` from variables
- [x] End-to-end test against the local HTTP fixture with all 3 invoices
  - All invoices scraped
  - Critical invoices (INV-001, INV-003) get emails
  - Non-critical invoice (INV-002) doesn't
  - CSV output contains all 3 rows
- [ ] Verify with `docker compose up -d` + worker + client against real InvoiceHub

All 44 tests pass (38 activity + 5 workflow + 1 integration).
