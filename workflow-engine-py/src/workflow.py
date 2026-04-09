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
        NodeResult,
        OutputNode,
        SendEmailNode,
        VariableValue,
        WebNode,
        WorkflowEdge,
        WorkflowInput,
        WorkflowNode,
        WorkflowResult,
    )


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


@workflow.defn
class ExecuteWorkflow:
    @workflow.run
    async def run(self, input: WorkflowInput) -> WorkflowResult:
        definition = input.definition
        variables: dict[str, VariableValue] = {**definition.variables, **input.inputs}

        final_variables = await execute_graph(
            definition.nodes, definition.edges, variables
        )

        workflow.logger.info("Workflow complete", final_variables)
        return WorkflowResult(final_variables=final_variables)


async def execute_graph(
    nodes: list[WorkflowNode],
    edges: list[WorkflowEdge],
    variables: dict[str, VariableValue],
) -> dict[str, VariableValue]:
    """Walk a graph of nodes, dispatching each to its activity (or handling
    ForEach inline). Returns the final variable bag after the graph terminates.
    Called recursively for ForEach sub-graphs."""
    activity_args: dict = {
        "start_to_close_timeout": timedelta(seconds=60),
        "retry_policy": RetryPolicy(
            initial_interval=timedelta(seconds=1),
            maximum_attempts=2,
        ),
    }

    # Find root node: the node with no incoming edges
    target_ids = {e.target for e in edges}
    root_node = next((n for n in nodes if n.id not in target_ids), None)
    if root_node is None:
        raise RuntimeError("No root node found (node with no incoming edges)")

    current_node_id: str | None = root_node.id

    while current_node_id is not None:
        node = next((n for n in nodes if n.id == current_node_id), None)
        if node is None:
            raise RuntimeError(f"Node not found: {current_node_id}")

        workflow.logger.info(f"Executing node {node.id} ({node.type})")

        match node:
            case WebNode():
                result = await workflow.execute_activity(
                    execute_web_node,
                    args=[node.data.actions, variables, edges, node.id],
                    **activity_args,
                )
            case ConditionalNode():
                result = await workflow.execute_activity(
                    execute_conditional_node,
                    args=[node.data, variables, edges, node.id],
                    **activity_args,
                )
            case SendEmailNode():
                result = await workflow.execute_activity(
                    execute_send_email_node,
                    args=[node.data, variables, edges, node.id],
                    **activity_args,
                )
            case OutputNode():
                result = await workflow.execute_activity(
                    execute_output_node,
                    args=[node.data, variables, edges, node.id],
                    **activity_args,
                )
            case ForEachNode():
                result = await _execute_foreach(node, variables, edges)
            case _:
                raise RuntimeError(f"Unknown node type: {node.type}")

        variables = result.variables
        current_node_id = result.next_node_id

    return variables


async def _execute_foreach(
    node: ForEachNode,
    variables: dict[str, VariableValue],
    edges: list[WorkflowEdge],
) -> NodeResult:
    """Run the embedded sub-graph once per item in the named list variable.
    Collects values listed in `aggregate_fields` from each iteration's final
    bag into outer lists of the same name."""
    items = variables.get(node.data.list_variable, [])
    if not isinstance(items, list):
        raise RuntimeError(
            f"ForEach '{node.id}' expected list_variable "
            f"'{node.data.list_variable}' to be a list, got {type(items).__name__}"
        )

    aggregates: dict[str, list[str]] = {
        name: [] for name in node.data.aggregate_fields
    }
    outer_variables = {**variables}

    for item in items:
        iteration_variables = {
            **outer_variables,
            node.data.item_variable: item,
        }

        iteration_result = await execute_graph(
            node.data.nodes,
            node.data.edges,
            iteration_variables,
        )

        # Per locked semantics: missing values become "" so each list is
        # exactly len(items) long.
        for name in node.data.aggregate_fields:
            value = iteration_result.get(name)
            aggregates[name].append("" if value is None else str(value))

    # Merge aggregated lists into the outer bag.
    # Per locked semantics: silent overwrite on name collision with an
    # existing outer variable. Workflow author is responsible for not
    # naming an aggregate field after an existing outer variable.
    for name, collected in aggregates.items():
        outer_variables[name] = collected

    next_node_id = determine_next_node(edges, node.id)
    return NodeResult(
        next_node_id=next_node_id,
        variables=outer_variables,
    )
