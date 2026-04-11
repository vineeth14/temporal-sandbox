import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from src.activities import (
        determine_next_node,
        execute_conditional_node,
        execute_output_node,
        execute_send_email_node,
        execute_web_node,
        make_http_request,
    )
    from src.types import (
        ConditionalNode,
        ForEachNode,
        OutputNode,
        SendEmailNode,
        VariableValue,
        WebNode,
        WorkflowEdge,
        WorkflowInput,
        WorkflowResult,
    )


class SubgraphNodeError(Exception):
    """Wraps an exception with the node ID where it occurred,
    so ForEach error handling can report which node failed."""

    def __init__(self, node_id: str, original: Exception):
        self.node_id = node_id
        self.original = original
        super().__init__(f"Node '{node_id}' failed: {original}")


@workflow.defn
class HelloWorld:
    """Hello-world workflow to verify Temporal setup."""

    @workflow.run
    async def run(self) -> str:
        answer = await workflow.execute_activity(
            make_http_request,
            start_to_close_timeout=timedelta(seconds=60),
            retry_policy=RetryPolicy(maximum_attempts=2),
        )
        return f"The answer is {answer}"


async def walk_subgraph(
    nodes: list,
    edges: list[WorkflowEdge],
    variables: dict[str, VariableValue],
    activity_id_prefix: str = "",
) -> dict[str, VariableValue]:
    """Walk a graph of nodes, executing each via Temporal activities.
    Returns the final variable bag."""
    target_ids = {e.target for e in edges}
    root_node = next(
        (n for n in nodes if n.id not in target_ids), None
    )
    if root_node is None:
        raise RuntimeError("No root node found (node with no incoming edges)")

    current_node_id: str | None = root_node.id

    while current_node_id is not None:
        node = next(
            (n for n in nodes if n.id == current_node_id), None
        )
        if node is None:
            raise RuntimeError(f"Node not found: {current_node_id}")

        workflow.logger.info(f"Executing node {node.id} ({node.type})")

        activity_kwargs: dict = {
            "start_to_close_timeout": timedelta(seconds=60),
            "retry_policy": RetryPolicy(
                initial_interval=timedelta(seconds=1),
                maximum_attempts=2,
            ),
        }
        if activity_id_prefix:
            activity_kwargs["activity_id"] = f"{activity_id_prefix}--{node.id}"

        try:
            match node:
                case WebNode():
                    result = await workflow.execute_activity(
                        execute_web_node,
                        args=[node.data.actions, variables, edges, node.id],
                        **activity_kwargs,
                    )
                case ConditionalNode():
                    result = await workflow.execute_activity(
                        execute_conditional_node,
                        args=[node.data, variables, edges, node.id],
                        **activity_kwargs,
                    )
                case SendEmailNode():
                    result = await workflow.execute_activity(
                        execute_send_email_node,
                        args=[node.data, variables, edges, node.id],
                        **activity_kwargs,
                    )
                case OutputNode():
                    result = await workflow.execute_activity(
                        execute_output_node,
                        args=[node.data, variables, edges, node.id],
                        **activity_kwargs,
                    )
                case ForEachNode():
                    variables = await _execute_for_each(
                        node, variables, edges, activity_id_prefix
                    )
                    current_node_id = determine_next_node(edges, node.id)
                    continue
                case _:
                    raise RuntimeError(f"Unknown node type: {node.type}")
        except SubgraphNodeError:
            raise
        except Exception as e:
            # Only wrap with SubgraphNodeError inside ForEach iterations
            # (activity_id_prefix is set). At the top level, let Temporal
            # handle the original exception naturally.
            if activity_id_prefix:
                raise SubgraphNodeError(node.id, e) from e
            raise

        variables = result.variables
        current_node_id = result.next_node_id

    return variables


async def _execute_for_each(
    node: ForEachNode,
    variables: dict[str, VariableValue],
    edges: list[WorkflowEdge],
    activity_id_prefix: str,
) -> dict[str, VariableValue]:
    """Execute a ForEachNode: iterate over an array, run the sub-graph per item,
    collect results into a list of dicts stored in result_variable."""
    items = variables.get(node.data.iterator_variable, [])
    if not isinstance(items, list):
        raise RuntimeError(
            f"Iterator variable '{node.data.iterator_variable}' is not a list"
        )

    async def run_iteration(i: int, item: VariableValue) -> dict[str, str]:
        iter_vars: dict[str, VariableValue] = {
            **variables,
            node.data.item_variable: item,
            node.data.index_variable: i + 1,
        }
        prefix = (
            f"{activity_id_prefix}--{node.id}--{item}"
            if activity_id_prefix
            else f"{node.id}--{item}"
        )
        final_vars = await walk_subgraph(
            node.data.sub_nodes, node.data.sub_edges, iter_vars, prefix
        )
        return {
            name: str(final_vars.get(name, ""))
            for name in node.data.collected_variables
        }

    results: list[dict[str, str]] = []

    if node.data.parallel:
        tasks = [run_iteration(i, item) for i, item in enumerate(items)]
        if node.data.on_error == "fail":
            try:
                results = list(await asyncio.gather(*tasks))
            except SubgraphNodeError as e:
                raise e.original from e.original
        else:
            raw = await asyncio.gather(*tasks, return_exceptions=True)
            for i, r in enumerate(raw):
                if isinstance(r, BaseException):
                    node_id = r.node_id if isinstance(r, SubgraphNodeError) else "unknown"
                    error_msg = str(r.original) if isinstance(r, SubgraphNodeError) else str(r)
                    results.append({
                        "error": error_msg,
                        "node": node_id,
                        "item": str(items[i]),
                    })
                else:
                    results.append(r)
    else:
        for i, item in enumerate(items):
            if node.data.on_error == "fail":
                try:
                    results.append(await run_iteration(i, item))
                except SubgraphNodeError as e:
                    raise e.original from e.original
            else:
                try:
                    results.append(await run_iteration(i, item))
                except SubgraphNodeError as e:
                    results.append({
                        "error": str(e.original),
                        "node": e.node_id,
                        "item": str(items[i]),
                    })
                except Exception as e:
                    results.append({
                        "error": str(e),
                        "node": "unknown",
                        "item": str(items[i]),
                    })

    return {**variables, node.data.result_variable: results}


@workflow.defn
class ExecuteWorkflow:
    @workflow.run
    async def run(self, input: WorkflowInput) -> WorkflowResult:
        definition = input.definition
        variables: dict[str, VariableValue] = {**definition.variables, **input.inputs}

        variables = await walk_subgraph(
            definition.nodes, definition.edges, variables
        )

        workflow.logger.info("Workflow complete", variables)
        return WorkflowResult(final_variables=variables)
