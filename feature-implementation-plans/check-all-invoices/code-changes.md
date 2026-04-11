# Code Changes

## Phase 2: Variable System Expansion

### Problem
The existing template system only supported `{{variable}}` for scalar strings and comma-joined arrays. ForEach needs to store iteration results as dicts and access their fields in templates — e.g., `{{item.customerName}}` or `{{invoiceResults[0].contactEmail}}`.

### Changes

**`types.py` — VariableValue expansion**

Added `dict[str, str]` and `list[dict[str, str]]` to the `VariableValue` union:

```python
VariableValue = str | int | list[str] | list[int] | dict[str, str] | list[dict[str, str]]
```

This lets ForEach store per-iteration collected variables as `{"customerName": "Acme", "amount": "12450.00"}` and aggregate them into a list under `result_variable`.

**`activities.py` — resolve_template accessor syntax**

Expanded the regex from `r"\{\{(\w+)\}\}"` to `r"\{\{(\w+(?:\[\d+\])?(?:\.\w+)?)\}\}"` and added three resolution paths:

1. `{{var[index].field}}` — index into a list, then access a dict field. Used by OutputNode/templates that reference specific ForEach results.
2. `{{var.field}}` — dot access into a dict. Used inside ForEach iterations where the current item is a dict.
3. `{{var}}` — unchanged scalar/array resolution (existing behavior preserved).

Extracted `_stringify()` helper to centralize None → `""`, list → comma-join, and other → `str()` conversion.

**Why not a full expression parser?** The three patterns cover all ForEach use cases without adding a parser dependency. The regex is easy to read and test. If more complex expressions are needed later, we can swap in a proper parser without changing the type system.

---

## Phase 3: ForEach Node & Workflow Engine

### Problem
The workflow engine's graph walker was a flat loop — it processed one node at a time with no concept of iteration. Adding ForEach required: (1) a node type that contains a sub-graph, (2) sub-graph execution that preserves Temporal's per-step replay guarantees, (3) structured result aggregation, and (4) configurable error handling.

### Changes

**`types.py` — ForEachNode type**

```python
class ForEachNodeData(BaseModel):
    iterator_variable: str          # array to iterate over
    item_variable: str              # current item's value
    index_variable: str             # 1-based index (for XPath positional selectors)
    result_variable: str            # stores list[dict[str, str]] of collected results
    collected_variables: list[str]  # which variables to collect per iteration
    sub_nodes: list["WorkflowNode"]
    sub_edges: list["WorkflowEdge"]
    parallel: bool = False
    on_error: Literal["fail", "continue"] = "fail"
```

`sub_nodes` and `sub_edges` define a complete sub-graph walked per iteration. This is a forward reference to `WorkflowNode` (which includes `ForEachNode`), resolved with `ForEachNodeData.model_rebuild()` at module load.

**Why a forward reference?** ForEachNode's data contains `list[WorkflowNode]`, and `WorkflowNode` is a union that includes `ForEachNode`. Pydantic v2 handles this via `model_rebuild()` — called once after all types are defined.

**`workflow.py` — walk_subgraph extraction**

The inline loop in `ExecuteWorkflow.run()` was extracted into `walk_subgraph(nodes, edges, variables, activity_id_prefix)`. This function:

- Finds the root node (no incoming edges)
- Walks the graph, dispatching each node to its activity
- Returns the final variable bag

Extraction was necessary because ForEach needs to recursively walk a sub-graph per iteration using the same logic as the main graph.

**`workflow.py` — ForEach execution**

`_execute_for_each(node, variables, edges, activity_id_prefix)` handles the iteration:

1. Reads the iterator array from `variables[iterator_variable]`
2. Per iteration: injects `item_variable` (current value) and `index_variable` (1-based) into a copy of the variable bag, then calls `walk_subgraph` on the sub-graph
3. Collects `collected_variables` from each iteration's final variables into a `dict[str, str]`
4. Stores the list of dicts in `result_variable`

**Sequential vs parallel:** Sequential uses a `for` loop. Parallel uses `asyncio.gather` — all iterations run concurrently as separate activity chains within the same workflow execution. Both preserve Temporal's per-step replay because each activity still gets its own event history entry.

**`workflow.py` — activity_id encoding**

When inside a ForEach, every activity gets a custom `activity_id`:

```python
activity_id = f"{node.id}--{item_value}"
```

This makes each iteration's activities distinguishable in the Temporal UI. Without it, multiple iterations of the same sub-node would share the same activity type name, making debugging difficult.

**`workflow.py` — SubgraphNodeError & error handling**

`SubgraphNodeError(node_id, original)` wraps exceptions inside sub-graph execution to track which node failed. It's **internal-only** — it must never reach Temporal's serialization boundary.

- **`on_error="fail"`**: Catches `SubgraphNodeError`, unwraps the original exception (`raise e.original from e.original`), and re-raises it. Temporal can serialize the original `ActivityError` and the workflow fails cleanly.
- **`on_error="continue"`**: Catches the error and produces `{"error": "...", "node": "...", "item": "..."}` in the results list. The workflow continues with the next iteration.

**Why unwrap?** Temporal's serialization can handle its own `ActivityError` but not arbitrary Python exceptions. If `SubgraphNodeError` propagated to the workflow boundary, Temporal would hang trying to serialize it. The unwrap ensures Temporal always sees a type it knows how to handle.

**`worker.py` / `client.py` — pydantic_data_converter**

Both the worker and client pass `pydantic_data_converter` to `Client.connect()`. Without this, Temporal can't serialize/deserialize Pydantic BaseModel instances used as activity arguments and return values. The test environment uses it too via `WorkflowEnvironment.start_local(data_converter=pydantic_data_converter)`.

---

## Phase 4: Output Node Changes

### Problem
The output node only supported parallel arrays mode — separate array variables zipped by index into CSV rows. ForEach produces a `list[dict[str, str]]` in a single variable. The output node needed a second mode to consume that directly.

### Changes

**`types.py` — OutputNodeData dual-mode fields**

`row_variables` became optional (`None` default) and two new optional fields were added:

- `source_variable` — names the `list[dict[str, str]]` variable to read from
- `field_mapping` — maps column names to dict keys (e.g. `{"Invoice Number": "invoiceNumber"}`)

Which mode the node uses is determined by which fields are present. This avoids a separate "mode" flag — the data itself is unambiguous.

**Why make `row_variables` optional instead of keeping it required with a default?** A required field with a default empty list would silently produce an empty CSV if someone forgot to set `source_variable`. Making it `None` means neither mode is active by default — you must explicitly choose one.

**`activities.py` — execute_output_node structured source path**

Added a branch at the top of the function: if `source_variable` and `field_mapping` are both set, iterate the list of dicts and build rows using `field_mapping`. Otherwise, fall back to the existing parallel arrays logic unchanged.

Error dicts (from `on_error="continue"` ForEach iterations) are skipped — any dict with an `"error"` key is excluded from the CSV. This keeps the output clean without requiring downstream nodes to understand ForEach error semantics. The error data is still in `invoiceResults` for anything that needs it.

---

## Phase 5: Workflow Definition + Integration

### Problem
The workflow definition in `workflow_definition.py` hardcoded `tr[1]` XPaths, processing only the first invoice. With ForEach and structured output now available, the definition needed to be restructured to process all invoices.

### Changes

**`workflow_definition.py` — DAG restructure**

The main graph collapsed from 6 nodes to 4: `login → scrape-list → forEach → output-csv`. The middle nodes (`scrape-detail`, `check-critical`, `send-email`) moved inside the ForEach's sub-graph.

`scrape-list` was simplified — it only scrapes `invoiceNumbers` now (the iterator array), not amounts or days overdue. Those are scraped per-invoice inside the sub-graph.

`scrape-detail` XPaths changed from `tr[1]` to `tr[{{invoiceIndex}}]`. The ForEach provides `invoiceIndex` as a 1-based counter, so each iteration scrapes the correct table row then clicks through to the detail page for customer name and email.

The "no" branch of `check-critical` has no outgoing edge in the sub-graph — `determine_next_node` returns `None` and the sub-graph walk ends. This is simpler than adding a dummy terminal node.

`output-csv` switched from parallel arrays to structured source mode, reading from `invoiceResults` with `field_mapping`.

**No changes needed to `llm.py` or `worker.py`.** The LLM mock already reads `invoiceAmount` and `daysOverdue` from the variable bag — the ForEach sub-graph sets those per iteration the same way the old single-invoice flow did. No new activities were introduced.

**`test_workflow.py` — integration test**

Added an `_InvoiceHubHandler` that mimics the real InvoiceHub: login page at `/`, list page at `/invoices` with linked invoice IDs, and detail pages at `/invoices/INV-xxx` with customer-name/customer-email divs.

The test imports the actual `INVOICE_EXPORT_WORKFLOW` definition (not a test-only copy), overrides `invoicehubUrl` to point at the fixture, and runs through Temporal's test environment. Verifies all 3 invoices are scraped, criticality decisions are correct (INV-001 and INV-003 critical, INV-002 not), and the CSV has all 3 rows.
