# Check All Invoices — Design Decisions

This document captures the full reasoning process behind the implementation approach for the check-all-invoices feature. It walks through the problems we identified, the options we considered, the tradeoffs we evaluated, and why we landed on the approach we did.

---

## 1. The Problem

The current workflow in `workflow_definition.py` hardcodes `//tbody/tr[1]/...` XPaths in the `scrape-detail` node. Only the first overdue invoice is ever detail-scraped, criticality-checked, or emailed. The `scrape-list` node already collects all invoices into arrays (`invoiceNumbers`, `invoiceAmounts`, `daysOverdues`), but everything downstream processes just one.

The goal: process every invoice through `scrape-detail -> check-critical -> send-email`, not just the first.

---

## 2. High-Level Approaches Considered

Four approaches were evaluated in `options.md`:

| Approach | Summary | Complexity |
|---|---|---|
| **ForEach Node** | New node type wrapping a sub-graph, executed once per array item | Medium |
| **Child Workflows** | Temporal child workflow per invoice, each with its own history | High |
| **Loop-back Edge** | Iterate node + backward edge, re-visiting earlier nodes | Low-Medium |
| **Batch Activities** | Make existing activities detect arrays and process each element | Low |

**Child workflows** are the most Temporal-native but add four separate design concerns (workflow identity, variable passing, result aggregation, child failure handling) for a scenario where the invoice count is small. The operational benefits (per-invoice observability, workflow-level retry) don't justify the complexity here.

**Loop-back edges** break the strict DAG property that the entire engine relies on — harder to visualize, analyze, and reason about cycles.

**Batch activities** are the smallest diff but make node behavior implicit — the same node silently behaves differently for scalars vs arrays, with no per-item control flow.

**ForEach** is the most principled extension of the DAG-as-data model. Loops are explicit and composable, no new Temporal API surface is needed, and the existing activity functions are reused without modification. This was the clear winner for the structural approach.

---

## 3. Keeping Execution at the Workflow Level (Not in Activities)

An early idea was to push sub-graph execution into a single Temporal activity per iteration — `execute_subgraph` would walk the sub-graph internally, calling the node logic directly (not through Temporal). Each iteration would appear as one activity from Temporal's perspective.

This was rejected because it violates Temporal's core design principles:

- **Loss of per-step durability.** If the activity crashes halfway through a 3-node sub-graph, Temporal has no idea where execution stopped. It retries the entire sub-graph from scratch. With workflow-level execution, every `execute_activity` call is a tracked event — Temporal replays completed steps from history and resumes where it left off.
- **Loss of per-step retry.** Activity-level retry means the whole sub-graph retries as a unit. Workflow-level execution gives each individual step its own retry policy.
- **Opaque history.** The Temporal UI would show one blob per iteration instead of the actual sequence of steps. Debugging becomes guesswork.

The correct approach: refactor the existing walk loop in `workflow.py` into a `walk_subgraph` helper that the `ForEachNode` handler calls per item. Every activity call within every iteration remains individually tracked by Temporal.

---

## 4. Aggregation — How N Results Become One Variable Bag

After the ForEach completes N iterations, each has produced its own variable bag. These need to merge back into the parent's variables for downstream nodes (particularly the output CSV node) to consume.

### Approach 1: Collected Arrays (Positional)

The ForEachNode declares `collected_variables: ["customerName", "notified", "contactEmail"]`. After all iterations complete, each collected variable becomes an array aligned by index with the iterator array:

```
invoiceNumbers:  ["INV-001",     "INV-002",    "INV-003"]     <- already existed
customerName:    ["Acme Corp",   "Globex",     "Initech"]     <- collected
notified:        ["yes",         "no",         "yes"]         <- collected
contactEmail:    ["a@acme.com",  "b@glob.com", "c@init.com"]  <- collected
```

This fits the existing type system (`VariableValue = str | int | list[str] | list[int]`). The output node already turns parallel arrays into CSV rows. No downstream changes needed.

The risk: alignment is implicit. If one array is accidentally shorter than another, `customerName[2]` silently maps to the wrong invoice. There is no structural guarantee that the arrays correspond.

### Approach 2: Structured Result Variable

Each iteration produces a dict. The ForEachNode collects them into a list stored in a single result variable:

```
invoiceResults: [
    {"customerName": "Acme",    "notified": "yes", "contactEmail": "a@acme.com"},
    {"customerName": "Globex",  "notified": "no",  "contactEmail": "b@glob.com"},
    {"customerName": "Initech", "notified": "yes", "contactEmail": "c@init.com"},
]
```

Each record is self-contained. There is nothing to misalign — an invoice's data belongs together structurally, not by coincidence of array position.

This requires expanding `VariableValue` to support dicts and updating `resolve_template` with accessor syntax and the output node with field mapping. More work, but a fundamentally better data model.

### Other Approaches Considered

**No merge (side-effects only):** Valid for iterations that only send emails or write logs. A degenerate case of either approach where no variables are collected. Not a separate strategy.

**Indexed variable names** (`customerName_0`, `customerName_1`): Pollutes the variable namespace. Template syntax can't reference dynamic names (`{{customerName_{{i}}}}` — nested templates don't exist). Downstream nodes can't consume them without new logic. Rejected.

### Decision: Approach 2 — Structured Result Variable

Parallel arrays work but encode relationships through implicit index alignment, which is fragile and unnatural. Structured dicts are the correct data model for records with named fields. The additional cost (template syntax, output node changes) is a one-time investment that makes the entire variable system more expressive.

---

## 5. Error Handling — What Happens When an Iteration Fails

The error handling strategy interacts directly with aggregation. Four strategies were evaluated.

### Strategy A: Fail-Fast

First failure stops everything. The workflow fails via Temporal.

- Simplest and most predictable.
- Right when partial output is meaningless ("the batch is all-or-nothing").
- No error tracking needed — Temporal's failure mechanism handles it.

### Strategy B: Continue with Placeholders

All iterations run. Failed ones produce empty strings in collected arrays. Errors tracked in a separate variable.

```
customerName:     ["Acme",  "",                              "Initech"]
iterationErrors:  ["",      "INV-002 | check-critical | ...", ""]
```

- Arrays stay aligned with the iterator.
- CSV output has visible empty rows for failed iterations.
- Works with the parallel arrays model (Approach 1).

### Strategy C: Skip Failed Iterations

Failed iterations excluded from collected arrays entirely.

```
invoiceNumbers:  ["INV-001", "INV-002", "INV-003"]   <- 3 items (original)
customerName:    ["Acme",    "Initech"]                <- 2 items (collected)
```

**Rejected.** This breaks the parallel arrays model — `customerName[1]` is "Initech" but `invoiceNumbers[1]` is "INV-002". The output CSV would be silently wrong. You'd have to filter the iterator array too, which means mutating a variable the workflow author didn't intend to change.

With structured dicts (Approach 2), skip doesn't have the alignment problem — each record is self-contained, so removing one doesn't corrupt the others. However, downstream nodes expecting a 1:1 mapping with the original iterator would still need to account for the shorter list.

### Strategy D: Continue with Status Array

Like B, but adds a per-iteration status array alongside the error variable. Marginally more structured than B, but arguably redundant — status is derivable from whether the error string is empty.

### Decision: Configurable — Fail-Fast or Continue

Both fail-fast and continue serve legitimate use cases. The choice belongs to the workflow author, not the engine:

```python
on_error: Literal["fail", "continue"] = "fail"
```

Default is fail-fast (safest). Opt into continue when partial results are acceptable. With structured dicts, a failed iteration is represented as a dict with an `error` field rather than empty strings across multiple arrays.

---

## 6. Error Traceability — Knowing Exactly What Failed

A separate problem from error handling strategy: when iteration 2 of 3 fails, the workflow and the humans debugging it need to know:

1. **Which item** — the iterator value (e.g. "INV-002")
2. **Which step** — the node that failed (e.g. "check-critical")
3. **What happened** — the error message (e.g. "LLM service timeout")

### The Problem with Temporal's Default History

Even with workflow-level execution (every activity individually tracked), Temporal's history shows:

```
ActivityTaskScheduled: execute_web_node
ActivityTaskScheduled: execute_web_node
ActivityTaskScheduled: execute_web_node
ActivityTaskFailed: execute_conditional_node    <- which invoice?
```

With parallel execution, activities from different iterations are interleaved. The history doesn't inherently tell you which iteration an activity belongs to.

### Solution: Two Layers of Traceability

**Layer 1 — Temporal activity IDs for operational debugging:**

Set `activity_id` on every activity call within the sub-graph to encode the iteration context:

```python
workflow.execute_activity(
    execute_web_node,
    args=[...],
    activity_id=f"{node.id}--{item_value}",  # "scrape-detail--INV-002"
    ...
)
```

Now Temporal's history and UI show:

```
ActivityTaskScheduled: id="scrape-detail--INV-001"
ActivityTaskScheduled: id="scrape-detail--INV-002"
ActivityTaskFailed:    id="check-critical--INV-002"    <- unambiguous
```

This gives humans full visibility when debugging in the Temporal UI. No code in the workflow needs to parse this — it's purely an operational tool.

**Layer 2 — Structured error data in workflow variables for programmatic access:**

With structured dicts, a failed iteration produces:

```python
{"error": "LLM service timeout", "node": "check-critical", "item": "INV-002"}
```

This lives in the result variable alongside successful results. Downstream nodes can inspect it — a conditional node could branch on whether any errors exist, or an output node could generate an error report.

The combination covers both audiences: the Temporal UI for operators, the variable bag for the workflow itself.

---

## 7. Template Syntax and Output Node Changes

Adopting structured dicts (Approach 2) requires changes to two systems that currently assume flat scalars and arrays.

### resolve_template

Currently: simple `{{variableName}}` regex replacement. Scalars resolve to strings, arrays join with commas.

Required additions:
- **Dot access:** `{{item.customerName}}` — resolve a field from a dict variable
- **Index access:** `{{invoiceResults[0].customerName}}` — resolve a field from a specific element in a list of dicts

Inside a ForEach sub-graph, the current iteration's dict is bound to the `item_variable` name (e.g. `"item"` or `"invoice"`). Templates within the sub-graph use `{{invoice.customerName}}` to access fields of the current iteration's record.

This is a meaningful expansion of the template language. It needs to be bounded — we support dot access for dict fields, not arbitrary expressions. No arithmetic, no comparisons, no function calls in templates.

### Output Node

Currently: parallel arrays model.
```python
columns=["Invoice Number", "Amount"]
row_variables=["invoiceNumbers", "amounts"]
```

Required change: support a list-of-dicts source.
```python
columns=["Invoice Number", "Amount"]
source_variable="invoiceResults"
field_mapping={"Invoice Number": "invoiceNumber", "Amount": "amount"}
```

The output node needs to handle both modes — the existing parallel arrays model for backward compatibility, and the new structured model for ForEach results. Which mode to use can be determined by which fields are present in `OutputNodeData` (`row_variables` vs `source_variable`).

---

## 8. Chosen Approach — Approach 2 + Option D

**Structural approach:** ForEach node with sub-graph walked at the workflow level. Every activity call within every iteration is individually tracked by Temporal for durability and replayability.

**Aggregation:** Structured result variable. Each iteration produces a dict. The ForEach collects them into a list. The variable type system expands to support dicts.

**Error handling:** Configurable per-ForEach — fail-fast (default) or continue. Failed iterations produce error dicts in the result list. Downstream nodes can inspect and branch on errors.

**Traceability:** Temporal activity IDs encode iteration context (`"node-id--item-value"`) for UI-level debugging. Error information is also captured in the structured result variable for programmatic access within the workflow.

### Why This Approach

1. **Temporal-native execution.** The sub-graph walk stays at the workflow level. Every activity is individually durable, retryable, and visible in Temporal's history. We don't work around Temporal — we use it as designed.

2. **Correct data model.** An invoice is a record with named fields, not a position in parallel arrays. Structured dicts model this naturally and eliminate alignment bugs. The additional cost to the template and output systems is a one-time investment.

3. **Full traceability.** Between structured activity IDs in Temporal and error dicts in the variable bag, both operators and the workflow itself know exactly what failed, where, and for which item.

4. **Configurable error behavior.** The workflow author decides whether partial failure is acceptable — the engine doesn't impose a one-size-fits-all policy.

5. **Principled DAG extension.** ForEach is an explicit, composable control flow node. It doesn't break the DAG property, doesn't add implicit behavior to existing nodes, and reuses all existing activity functions without modification.

### What It Costs

- `VariableValue` type expansion and downstream handling (resolve_template, output node)
- Template syntax additions (dot access, index access)
- Output node dual-mode support (parallel arrays + structured source)
- More implementation work than the minimal parallel-arrays approach (~2-3x)

The cost is front-loaded. Once the variable system supports structured data, future features (nested workflows, richer data transformations, typed outputs) become significantly easier.

### ForEachNode Type

```python
@dataclass
class ForEachNodeData:
    iterator_variable: str          # "invoiceNumbers" — array to iterate over
    item_variable: str              # "invoice" — name for current iteration's dict
    index_variable: str             # "invoiceIndex" — 1-based position
    result_variable: str            # "invoiceResults" — list of dicts after completion
    collected_variables: list[str]  # ["customerName", "notified", "contactEmail"]
    sub_nodes: list[WorkflowNode]
    sub_edges: list[WorkflowEdge]
    parallel: bool = False
    on_error: Literal["fail", "continue"] = "fail"

@dataclass
class ForEachNode:
    id: str
    data: ForEachNodeData
    type: Literal["forEach"] = "forEach"
```

On completion, each iteration's collected variables are bundled into a dict and appended to `result_variable`. Failed iterations (when `on_error="continue"`) produce `{"error": "...", "node": "...", "item": "..."}` instead.
