# Node Dependencies — Patterns and Current Behavior

---

## Q: What happens if you create a non-sequential workflow definition today — will it be handled correctly?

No — and it fails **silently**.

The issue is in `determine_next_node` in `activities.py:187`:

```python
edge = next((e for e in edges if e.source == node_id), None)
```

`next()` returns the **first** matching edge and ignores the rest. If node A has two outgoing edges (to B and C for parallel execution), only one of them — whichever appears first in the `edges` list — is returned as `next_node_id`. The other branch is silently dropped.

The workflow continues executing only that one branch sequentially, completely unaware the other branch was supposed to run. No error, no warning — you would only notice if you counted how many nodes actually executed.

The root-finding step in `workflow.py:47-50` is fine for fan-in nodes (a fan-in node has two incoming edges, but the logic just checks "has any incoming edge").

**In summary:** a non-sequential definition won't crash — it will silently execute only one of the parallel branches, losing the other entirely.
