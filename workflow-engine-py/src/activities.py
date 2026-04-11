import re

import httpx
from temporalio import activity

from src.types import (
    Action,
    ConditionalNodeData,
    NodeResult,
    OutputNodeData,
    SendEmailNodeData,
    VariableValue,
    WorkflowEdge,
)
from src.util.llm import evaluate_branch
from src.util.session import Session


@activity.defn
async def make_http_request() -> str:
    """
    Simple hello-world activity to verify Temporal is working.
    Makes an HTTP request to httpbin.org and returns "42".
    """
    async with httpx.AsyncClient() as client:
        response = await client.get("https://httpbin.org/get?answer=42")
        data = response.json()
    return data["args"]["answer"]


@activity.defn
async def execute_web_node(
    actions: list[Action],
    variables: dict[str, VariableValue],
    edges: list[WorkflowEdge],
    node_id: str,
) -> NodeResult:
    """
    Execute a Web node's actions sequentially against a web page.
    In production, this would run actions via Selenium. Here we use HTTP + lxml.
    """
    session = Session()
    updates: dict[str, VariableValue] = {}

    for action in actions:
        merged = {**variables, **updates}
        match action.type:
            case "Open":
                await session.navigate(resolve_template(action.url, merged))
            case "Click":
                await session.click(resolve_template(action.xpath, merged))
            case "Scrape":
                value = session.scrape(resolve_template(action.xpath, merged))
                updates[action.variable] = value
            case "ScrapeAll":
                values = session.scrape_all(resolve_template(action.xpath, merged))
                updates[action.variable] = values
            case "Input":
                # Input actions are handled by form submission in the Click action
                pass

    next_node_id = determine_next_node(edges, node_id)
    return NodeResult(
        next_node_id=next_node_id,
        variables={**variables, **updates},
    )


@activity.defn
async def execute_conditional_node(
    data: ConditionalNodeData,
    variables: dict[str, VariableValue],
    edges: list[WorkflowEdge],
    node_id: str,
) -> NodeResult:
    """
    Execute a Conditional node by calling the (mocked) LLM service.
    In production, this evaluates branches using either rules or LLM instructions.
    """
    resolved_prompt = resolve_template(data.prompt, variables)
    result = evaluate_branch(resolved_prompt, variables)
    branch_handle = result["branch_handle"]

    next_node_id = determine_next_node(edges, node_id, branch_handle)

    updated_variables = {**variables}
    if data.output_variable:
        updated_variables[data.output_variable] = branch_handle

    return NodeResult(
        next_node_id=next_node_id,
        variables=updated_variables,
    )


@activity.defn
async def execute_send_email_node(
    data: SendEmailNodeData,
    variables: dict[str, VariableValue],
    edges: list[WorkflowEdge],
    node_id: str,
) -> NodeResult:
    """
    Execute a SendEmail node -- resolves templates and logs email (simulates sending).
    """
    to = resolve_template(data.to, variables)
    subject = resolve_template(data.subject, variables)
    body = resolve_template(data.body, variables)
    activity.logger.info(f"[EMAIL] To: {to}, Subject: {subject}, Body: {body}")

    next_node_id = determine_next_node(edges, node_id)
    return NodeResult(
        next_node_id=next_node_id,
        variables=variables,
    )


@activity.defn
async def execute_output_node(
    data: OutputNodeData,
    variables: dict[str, VariableValue],
    edges: list[WorkflowEdge],
    node_id: str,
) -> NodeResult:
    """
    Execute an Output node -- builds CSV and stores it in a variable.

    Two modes:
    - Structured source: source_variable points to a list[dict], field_mapping maps columns to dict keys.
    - Parallel arrays: row_variables names arrays that are zipped by index into rows.
    """
    header = ",".join(data.columns)

    if data.source_variable is not None and data.field_mapping is not None:
        # Structured source mode: each dict in the list becomes a CSV row.
        # Dicts with an "error" key are failed ForEach iterations — skip them.
        source = variables.get(data.source_variable)
        if not isinstance(source, list):
            source = []

        rows: list[str] = []
        for record in source:
            if not isinstance(record, dict) or "error" in record:
                continue
            row_values = [str(record.get(data.field_mapping.get(col, ""), "")) for col in data.columns]
            rows.append(",".join(row_values))
    else:
        # Parallel arrays mode (existing behavior): zip arrays by index position.
        row_vars = data.row_variables or []
        max_len = max(
            (len(variables[name]) if isinstance(variables.get(name), list) else 1
             for name in row_vars),
            default=0,
        )

        rows = []
        for i in range(max_len):
            row_values = []
            for name in row_vars:
                val = variables.get(name)
                if isinstance(val, list):
                    row_values.append(str(val[i]) if i < len(val) else "")
                else:
                    row_values.append(str(val or "") if i == 0 else "")
            rows.append(",".join(row_values))

    csv_output = header + "\n" + "\n".join(rows)
    activity.logger.info(f"[OUTPUT] {csv_output}")

    updated_variables = {**variables, data.output: csv_output}
    next_node_id = determine_next_node(edges, node_id)
    return NodeResult(
        next_node_id=next_node_id,
        variables=updated_variables,
    )


# --- Helpers ---


def resolve_template(template: str, variables: dict[str, VariableValue]) -> str:
    # Matches: {{var}}, {{var.field}}, {{var[0]}}, {{var[0].field}}
    pattern = r"\{\{(\w+(?:\[\d+\])?(?:\.\w+)?)\}\}"

    def replacer(match: re.Match) -> str:
        expr = match.group(1)

        # {{var[index].field}} or {{var[index]}}
        index_match = re.match(r"^(\w+)\[(\d+)\](?:\.(\w+))?$", expr)
        if index_match:
            var_name = index_match.group(1)
            index = int(index_match.group(2))
            field = index_match.group(3)
            val = variables.get(var_name)
            if not isinstance(val, list) or index >= len(val):
                return ""
            element = val[index]
            if field and isinstance(element, dict):
                return str(element.get(field, ""))
            return _stringify(element)

        # {{var.field}}
        dot_match = re.match(r"^(\w+)\.(\w+)$", expr)
        if dot_match:
            var_name = dot_match.group(1)
            field = dot_match.group(2)
            val = variables.get(var_name)
            if isinstance(val, dict):
                return str(val.get(field, ""))
            return ""

        # {{var}} — simple variable (existing behavior)
        val = variables.get(expr)
        return _stringify(val)

    return re.sub(pattern, replacer, template)


def _stringify(val: VariableValue | None) -> str:
    if val is None:
        return ""
    if isinstance(val, list):
        return ",".join(str(v) for v in val)
    return str(val)


def determine_next_node(
    edges: list[WorkflowEdge],
    node_id: str,
    branch: str | None = None,
) -> str | None:
    if branch:
        edge = next(
            (e for e in edges if e.source == node_id and e.branch_handle == branch),
            None,
        )
    else:
        edge = next((e for e in edges if e.source == node_id), None)
    return edge.target if edge else None
