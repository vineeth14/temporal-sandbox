# Check All Invoices — Implementation Options

## Problem

The `scrape-detail` node in `workflow_definition.py` hardcodes `//tbody/tr[1]/...` XPaths, so only the first overdue invoice is ever detail-scraped, checked for criticality, or emailed. `scrape-list` already collects all invoices as arrays — the bottleneck is everything after it.

---

## Option 1: `ForEach` Node (sub-graph per item)

### What it is

A new `ForEachNode` type that wraps a sub-graph (its own nodes + edges) and an iterator variable. The workflow runner executes the sub-graph once per element in the iterator array. Everything runs inside the single `ExecuteWorkflow` Temporal workflow — no new Temporal entity is created.

A sub-graph is just a nested set of nodes + edges stored as data inside the `ForEachNode`. The same `ExecuteWorkflow.run()` function in `workflow.py` processes it by running its existing walk loop on the smaller set of nodes.

### DAG shape

```
scrape-list → forEach(invoiceNumbers) → output-csv
                   └─ sub-graph: scrape-detail → check-critical → send-email
```

### Changes required

- `types.py`: Add `ForEachNodeData(iterator_variable, item_variable, sub_nodes, sub_edges)` and `ForEachNode`
- `workflow.py`: Factor the existing walk loop into a reusable `walk_subgraph()` helper; handle `ForEachNode` by calling it per item:
  ```python
  case ForEachNode():
      items = variables[node.data.iterator_variable]
      for item in items:
          child_vars = {**variables, node.data.item_variable: item}
          child_vars = await walk_subgraph(node.data.sub_nodes, node.data.sub_edges, child_vars)
      variables = merge_results(variables, child_vars)
  ```
- `workflow_definition.py`: Move `scrape-detail → check-critical → send-email` inside the `ForEachNode`; update `scrape-detail` XPaths to use an index variable instead of hardcoded `tr[1]`

### Parallelism

Supported — replace the `for` loop with `asyncio.gather`:

```python
case ForEachNode():
    items = variables[node.data.iterator_variable]
    results = await asyncio.gather(*[
        walk_subgraph(node.data.sub_nodes, node.data.sub_edges, {**variables, node.data.item_variable: item})
        for item in items
    ])
    variables = merge_results(variables, results)
```

All invoice sub-graphs run concurrently within the same Temporal workflow. This is a one-line change to the runner once the `ForEachNode` handler exists.

### Tradeoffs

- Most principled extension of the DAG-as-data model — loops are explicit and composable
- No new Temporal API surface — just Python loops calling existing activity functions
- Sequential or parallel — controlled by a single flag or by swapping `for` for `asyncio.gather`
- A failure in one iteration propagates up and affects the whole batch unless you add `return_exceptions=True` handling
- Sub-graph nodes/edges must be serializable as part of `WorkflowInput` (dataclasses handle this, but union types need care)

### Complexity: Medium

Adds one new node type and one helper function. Everything else reuses existing machinery.

---

## Option 2: Temporal Child Workflows (fan-out)

### What it is

After `scrape-list`, the parent workflow spawns one `ExecuteWorkflow` child per invoice using `workflow.execute_child_workflow()`. Each child independently runs `scrape-detail → check-critical → send-email` for one invoice with its own Temporal workflow ID and history. The parent waits for all children, then runs `output-csv`.

### DAG shape

```
login → scrape-list → [FanOutNode: spawn child per invoice] → output-csv
                           child: scrape-detail → check-critical → send-email
```

### Changes required

- `types.py`: Add `FanOutNode(child_definition, iterator_variable, collected_variables)`
- `workflow.py`: Handle `FanOutNode` by constructing per-child `WorkflowInput` and calling `workflow.execute_child_workflow()`, collect results:
  ```python
  results = await asyncio.gather(*[
      workflow.execute_child_workflow(
          ExecuteWorkflow,
          WorkflowInput(definition=node.data.child_definition, inputs={..., item_var: item}),
          id=f"invoice-{item}"
      )
      for item in items
  ])
  all_notified = [r.final_variables["notified"] for r in results]
  ```
- `workflow_definition.py`: The per-invoice sub-graph becomes a separate `WorkflowDefinition` stored in the `FanOutNode` data
- `run/worker.py`: No changes needed if reusing `ExecuteWorkflow` as the child class

### Additional concerns not present in ForEach

1. **Child workflow identity** — each child needs a unique, stable workflow ID; re-runs can conflict without a `workflow_id_reuse_policy`
2. **Per-child `WorkflowInput` construction** — requires slicing the parent's variable bag and building a self-contained definition per child
3. **Result aggregation** — explicit contract: which variables does each child produce, and how do they combine into parent variables?
4. **Child failure handling** — `asyncio.gather` raises on first failure by default; need `return_exceptions=True` and per-item error logic so one invoice doesn't kill the rest

### Parallelism

Supported natively — `asyncio.gather` over `execute_child_workflow` calls spawns all children concurrently. Each child runs its full sub-graph in parallel with the others, with independent Temporal histories.

### Tradeoffs

- Best Temporal-native approach — each invoice gets its own retry policy, timeout, and history
- Sequential or parallel — same `asyncio.gather` pattern as ForEach, but at the workflow level instead of activity level
- Each child is independently inspectable in the Temporal UI
- Most complex: new Temporal API surface, workflow ID management, per-child definition construction, explicit result aggregation — four separate design concerns

### Complexity: High

---

## Option 3: Loop-back Edge / `IterateNode`

### What it is

Add an `IterateNode` that increments an index variable and a special loop edge that points backward in the graph. The workflow engine re-routes to an earlier node until the index is exhausted.

### DAG shape

```
scrape-list → scrape-detail → check-critical → send-email → iterate
                 ↑_________________________(loop if index < len)__↑
                                                                  ↓
                                                              output-csv
```

### Changes required

- `types.py`: Add `IterateNode(array_variable, index_variable)` and a loop flag on `WorkflowEdge`
- `workflow.py`: The current walk assumes a DAG; must handle back-edges without infinite loops (detect via `IterateNode` sentinel)
- `workflow_definition.py`: Change `scrape-detail` XPaths to use `{{invoiceIndex}}` for indexed row access; add the `IterateNode` + loop edge + exit edge
- `util/session.py`: XPath index substitution must work correctly with integer variables (already supported via `resolve_template`)

### Tradeoffs

- Fewest new abstractions — no nested sub-graphs
- Breaks strict DAG property — harder to statically analyze, visualize, or detect cycles/deadlocks
- Sequential only, no parallelism
- Exit condition (stop looping vs. go to `output-csv`) requires either a second conditional node or a built-in "exhausted" branch on `IterateNode`

### Complexity: Low–Medium

---

## Option 4: Batch-aware Activities (minimal change)

### What it is

Keep the DAG structure identical. Change `scrape-detail` to collect arrays for `customerName` and `contactEmail`. Modify `execute_conditional_node` and `execute_send_email_node` to detect array inputs and process each element.

### Changes required

- `workflow_definition.py`: Change `scrape-detail` actions from `Scrape` to `ScrapeAll` for `customerName` and `contactEmail`; remove hardcoded `tr[1]`
- `activities.py` → `execute_conditional_node`: If referenced variables are arrays, iterate and evaluate branch per element; return array result
- `activities.py` → `execute_send_email_node`: If `to` resolves to a list, send one email per item
- `activities.py` → `resolve_template`: Needs an index-aware variant for per-item resolution (current version joins arrays with commas)

### Tradeoffs

- Smallest diff — no new node types, no structural changes
- Implicit behavior: the same node type silently behaves differently for scalars vs. arrays — surprising and hard to reason about
- No per-item control flow — you can't skip the email for one invoice and process the next; all-or-nothing
- Hardest to extend further (e.g., "stop after first critical invoice")

### Complexity: Low

---

## Summary

Both `ForEach` and child workflows support parallelism via `asyncio.gather`. The difference is not whether parallelism is possible — it's what runs in parallel:

- `ForEach`: activities run in parallel, all within the same Temporal workflow history
- Child workflows: full Temporal workflows run in parallel, each with its own history and retry boundary

`IterateNode` is the only option that is inherently sequential (back-edges don't compose with `asyncio.gather`).

| Option           | DAG stays clean | Temporal-native | Parallelism                  | Complexity |
| ---------------- | --------------- | --------------- | ---------------------------- | ---------- |
| ForEach node     | Yes             | No              | Yes (sequential or parallel) | Medium     |
| Child workflows  | Yes             | Yes             | Yes (sequential or parallel) | High       |
| Loop-back edge   | No              | No              | No                           | Low–Medium |
| Batch activities | Yes             | No              | No                           | Low        |

**Recommended path:** `ForEach` with `asyncio.gather` is the most consistent with the existing DAG-as-data architecture, reuses all existing activity functions, and gets concurrency without child workflow overhead. Child workflows are the right choice only if you need per-invoice retry at the workflow level or independent observability in the Temporal UI.

Good — let me walk through the actual code changes each option requires, step by step, so you can see exactly where the complexity comes from.

---

How ForEach would work

The core insight: workflow.py's walk loop already does everything needed. ForEach just means calling that same loop again on a smaller set of nodes.

Step 1 — today's walk loop in workflow.py:54–102:
current_node_id: str | None = root_node.id
while current_node_id is not None:
node = next((n for n in definition.nodes if n.id == current_node_id), None)
match node:
case WebNode(): result = await workflow.execute_activity(execute_web_node, ...)
case ConditionalNode(): result = await workflow.execute_activity(...)
...
variables = result.variables
current_node_id = result.next_node_id

Step 2 — refactor that into a helper:
async def walk_subgraph(nodes, edges, variables):
target_ids = {e.target for e in edges}
current_id = next(n.id for n in nodes if n.id not in target_ids)
while current_id is not None:
node = next(n for n in nodes if n.id == current_id) # same match statement, same execute_activity calls
...
variables = result.variables
current_id = result.next_node_id
return variables

The main run() just calls walk_subgraph(definition.nodes, definition.edges, variables) now.

Step 3 — handle ForEachNode in the match:
case ForEachNode():
items = variables[node.data.iterator_variable] # e.g. invoiceNumbers # sequential:
for i, item in enumerate(items):
child_vars = {**variables, node.data.item_variable: item, "invoiceIndex": i + 1}
child_vars = await walk_subgraph(node.data.sub_nodes, node.data.sub_edges, child_vars) # parallel (one line change):
results = await asyncio.gather(\*[
walk_subgraph(node.data.sub_nodes, node.data.sub_edges, {**variables, node.data.item_variable: item, "invoiceIndex": i + 1})
for i, item in enumerate(items)
])

Step 4 — workflow_definition.py restructure:

- The scrape-detail → check-critical → send-email chain moves inside the ForEachNode's sub_nodes/sub_edges
- scrape-detail XPaths change from //tbody/tr[1]/... to //tbody/tr[{{invoiceIndex}}]/...

That's it. No new Temporal APIs. The execute_web_node, execute_conditional_node, execute_send_email_node activities don't change at all.

---

How child workflows would work

Child workflows need everything ForEach needs, plus four additional concerns:

Concern 1 — Child workflow identity

Every Temporal workflow needs a unique ID. You'd construct it from the parent's ID:

id=f"{workflow.info().workflow_id}-invoice-{invoice_number}"

This introduces workflow.info() — a new Temporal API call. And raises a question: if the parent workflow retries (say it crashes mid-loop), it tries to spawn
children with the same IDs again. You need to set a reuse policy:

from temporalio.common import WorkflowIDReusePolicy

workflow.execute_child_workflow(
ExecuteWorkflow,
...,
id=f"{workflow.info().workflow_id}-invoice-{item}",
id_reuse_policy=WorkflowIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY,
)

ForEach has no concept of workflow IDs — it's invisible to Temporal at that level.

Concern 2 — Explicit variable passing contract

With ForEach, the sub-graph gets the full parent variable bag automatically — it's just a Python dict passed into walk_subgraph().

With child workflows, each child is a separate Temporal workflow that knows nothing about the parent. You have to explicitly decide what to pass in:

WorkflowInput(
definition=node.data.child_definition,
inputs={
"invoicehubUrl": variables["invoicehubUrl"], # has to be explicit
"username": variables["username"], # has to be explicit
"password": variables["password"], # has to be explicit
"invoiceIndex": i + 1,
}
)

This means FanOutNode needs a passed_variables field listing what to slice from the parent bag. Miss one and the child silently gets an empty string from
resolve_template.

Concern 3 — Result aggregation contract

Each child returns WorkflowResult(final_variables={...}). The parent has to know which variables to pull out and how to merge them:

results = await asyncio.gather(\*child_futures, return_exceptions=True)

# explicit aggregation — FanOutNode needs to declare what to collect

for key in node.data.collected_variables: # e.g. ["notified"]
variables[key] = [
r.final_variables[key]
for r in results
if not isinstance(r, Exception)
]

With ForEach, the sub-graph's final variable bag just becomes the next iteration's starting bag — no aggregation contract needed.

Concern 4 — The child definition must be self-contained

The FanOutNode must carry a complete WorkflowDefinition for the per-invoice sub-graph — stored in its data, serialized as part of WorkflowInput, shipped to
Temporal. This is the same sub-graph as ForEach uses, but now it needs to round-trip through Temporal's serialization and be reconstructed on the other side
as a valid WorkflowDefinition with typed nodes.

With ForEach, the sub-graph is just Python objects inside the ForEachNode — it lives in the same workflow process and never gets independently serialized.

The real advantages child workflows add over ForEach are:

1. History size management (the only meaningful one for this codebase)

Every execute_activity call adds events to the workflow's history. In ForEach, the parent history grows as N invoices × 3 activities per invoice. Temporal
has a hard default limit of ~50,000 events per workflow. For a small invoice list this doesn't matter, but if N gets large, you'll eventually hit it.

With child workflows, the parent history only records "spawned child, child completed" — a handful of events regardless of N. Each child has its own compact
3-event history.

2. Workflow-level retries per invoice

With ForEach you only get activity-level retries (configured on each execute_activity call). If an activity exhausts its retries, the whole workflow fails
unless you explicitly catch it.

Child workflows can be retried at the workflow level — meaning the entire scrape-detail → check-critical → send-email sequence for one invoice can restart
from scratch. This is useful if the failure isn't in one activity but in the sequence (e.g. scrape succeeds, but the page state is stale by the time
check-critical runs).

---

For this specific workflow with a typical overdue invoice list (likely single digits to low tens of invoices), neither of those advantages matters in
practice. ForEach gives you the same correctness and durability with significantly less complexity. Child workflows would only be worth it if:

- Invoice counts could grow into the hundreds/thousands (history limit concern), or
- You need per-invoice observability in the Temporal UI for operational reasons
