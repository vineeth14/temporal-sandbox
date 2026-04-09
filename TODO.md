# ForEach Feature — Implementation Plan

Process every overdue invoice instead of only the first. Adds a `ForEachNode` that
runs an embedded sub-graph once per item in a list variable, with optional per-iteration
value collection via `aggregate_fields`.

---

## Phase 1 — Data Model (`types.py`)

Add the new node type. No other files change in this phase.

- [ ] Add `ForEachNodeData` dataclass
  - `list_variable: str` — name of the outer list variable to iterate over (e.g. `"invoiceNumbers"`)
  - `item_variable: str` — variable name injected into the bag each iteration (e.g. `"currentInvoiceId"`)
  - `nodes: list[WorkflowNode]` — sub-graph nodes
  - `edges: list[WorkflowEdge]` — sub-graph edges
  - `aggregate_fields: list[str]` — variables to collect across iterations into outer lists (default `[]`)
- [ ] Add `ForEachNode` dataclass (`id`, `data: ForEachNodeData`, `type: Literal["forEach"]`)
- [ ] Add `ForEachNode` to the `WorkflowNode` union type

### `aggregate_fields` semantics — locked

- **Per-iteration value:** after each iteration, look up each name in the iteration's
  final variable bag. If present, append the value. If absent, **append empty string**
  (`""`) so every iteration produces exactly one entry per field. Matches how
  `output-csv` already handles missing values, and keeps the resulting lists aligned
  with iteration count.
- **Name collisions with the outer bag:** if a name in `aggregate_fields` already
  exists in the outer variable bag before the loop, the engine **silently overwrites
  it** with the collected list. No validation. Documented as a foot-gun — workflow
  authors are responsible for not naming an aggregate field after an existing outer
  variable. Revisit if it bites us in practice.

---

## Phase 2 — Engine Refactor (`workflow.py`)

Two changes: extract the graph-walking logic into a reusable helper, then add ForEach
handling that calls it recursively for the sub-graph.

- [ ] Extract the graph-walking loop from `ExecuteWorkflow.run` into a standalone
  async helper `execute_graph(nodes, edges, variables) -> dict[str, VariableValue]`
  - Same logic as today: find root, loop until `next_node_id` is None, dispatch activities
  - `ExecuteWorkflow.run` becomes a thin wrapper that calls `execute_graph` and wraps
    the result in `WorkflowResult`
- [ ] Add `ForEachNode` case to the `match` block inside `execute_graph`
  - Get the list: `items = variables[node.data.list_variable]`
  - Snapshot which keys exist in the outer bag before the loop starts (for aggregate tracking)
  - For each item:
    - Inject `item_variable` into a copy of the variable bag
    - Call `execute_graph` recursively with the sub-graph nodes/edges and the updated bag
    - For each name in `aggregate_fields`: append the iteration's value to an outer list
      of the same name (create the list on first iteration)
  - Merge accumulated lists back into outer variables
  - Call `determine_next_node` on the outer edges and return `NodeResult`

---

## Phase 3 — Workflow Definition (`workflow_definition.py`)

Rewrite the static graph to use the new node. Two sub-tasks: fix `scrape-detail` to
navigate by invoice ID, then wrap the per-invoice nodes in a `ForEachNode`.

- [ ] Rewrite `scrape-detail` node
  - Replace `OpenAction` URL from `{{invoicehubUrl}}/invoices?status=overdue` to
    `{{invoicehubUrl}}/invoices/{{currentInvoiceId}}`
  - Remove the two `tr[1]` `ScrapeAction`s for `invoiceAmount` and `daysOverdue`
    (those are on the list page — detail page has them too, keep scraping from detail)
  - Remove the `ClickAction` (no longer needed — navigating directly by ID)
  - Keep the `ScrapeAction`s for `customerName` and `contactEmail` (still on detail page)
  - Add `ScrapeAction`s for `invoiceAmount` and `daysOverdue` using the detail page
    CSS class selectors (`invoice-amount`, etc.)
- [ ] Wrap `scrape-detail`, `check-critical`, `send-email` inside a `ForEachNode`
  - `list_variable = "invoiceNumbers"`
  - `item_variable = "currentInvoiceId"`
  - `aggregate_fields = ["customerName", "contactEmail"]` — demonstrate the feature
  - Move the three nodes and their connecting edges into `ForEachNodeData.nodes/edges`
- [ ] Update outer edges
  - `scrape-list` → `forEach` (was `scrape-list` → `scrape-detail`)
  - `forEach` → `output-csv` (was `send-email` → `output-csv`)
  - Remove outer edges that are now inside the sub-graph

---

## Out of scope (Feature 2)

- Self-healing XPath via `generate_xpath` in `util/llm.py`
- Parallel ForEach execution
- Nested ForEach (ForEach inside ForEach)
