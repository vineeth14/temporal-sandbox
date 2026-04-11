from typing import Literal

from pydantic import BaseModel, Field

# Variable value types: str, int, list[str], list[int], dict[str, str], list[dict[str, str]]
VariableValue = str | int | list[str] | list[int] | dict[str, str] | list[dict[str, str]]


# --- Actions (within Web nodes) ---


class OpenAction(BaseModel):
    id: str
    url: str  # supports {{variable}} templates
    type: Literal["Open"] = "Open"


class ClickAction(BaseModel):
    id: str
    xpath: str
    type: Literal["Click"] = "Click"


class ScrapeAction(BaseModel):
    id: str
    xpath: str
    variable: str  # variable name to store scraped value
    type: Literal["Scrape"] = "Scrape"


class ScrapeAllAction(BaseModel):
    id: str
    xpath: str
    variable: str  # variable name to store scraped values as list[str]
    type: Literal["ScrapeAll"] = "ScrapeAll"


class InputAction(BaseModel):
    id: str
    xpath: str
    value: str  # supports {{variable}} templates
    type: Literal["Input"] = "Input"


Action = OpenAction | ClickAction | ScrapeAction | ScrapeAllAction | InputAction


# --- Nodes ---


class WebNodeData(BaseModel):
    actions: list[Action]


class WebNode(BaseModel):
    id: str
    data: WebNodeData
    type: Literal["web"] = "web"


class ConditionalNodeData(BaseModel):
    prompt: str  # natural language instruction for LLM, supports {{variable}} templates
    output_variable: str | None = None  # variable name to store the decision


class ConditionalNode(BaseModel):
    id: str
    data: ConditionalNodeData
    type: Literal["conditional"] = "conditional"


class SendEmailNodeData(BaseModel):
    to: str  # supports {{variable}} templates
    subject: str  # supports {{variable}} templates
    body: str  # supports {{variable}} templates


class SendEmailNode(BaseModel):
    id: str
    data: SendEmailNodeData
    type: Literal["sendEmail"] = "sendEmail"


class OutputNodeData(BaseModel):
    format: str  # "csv"
    columns: list[str]  # CSV header column names
    output: str  # variable name to store the CSV output in
    # Parallel arrays mode (existing)
    row_variables: list[str] | None = None  # variable names whose values populate each CSV row
    # Structured source mode (ForEach results)
    source_variable: str | None = None  # list-of-dicts variable to read rows from
    field_mapping: dict[str, str] | None = None  # column name -> dict field name


class OutputNode(BaseModel):
    id: str
    data: OutputNodeData
    type: Literal["output"] = "output"


class ForEachNodeData(BaseModel):
    iterator_variable: str          # array variable to iterate over
    item_variable: str              # name for the current item's scalar value
    index_variable: str             # name for the 1-based index variable
    result_variable: str            # variable to store list[dict[str, str]] of collected results
    collected_variables: list[str]  # variable names to collect from each iteration into result dicts
    sub_nodes: list["WorkflowNode"]
    sub_edges: list["WorkflowEdge"]
    parallel: bool = False
    on_error: Literal["fail", "continue"] = "fail"


class ForEachNode(BaseModel):
    id: str
    data: ForEachNodeData
    type: Literal["forEach"] = "forEach"


WorkflowNode = WebNode | ConditionalNode | SendEmailNode | OutputNode | ForEachNode


# --- Edges ---


class WorkflowEdge(BaseModel):
    id: str
    source: str
    target: str
    branch_handle: str | None = None  # "yes" or "no" for conditional branches


# --- Workflow Definition ---


class WorkflowDefinition(BaseModel):
    nodes: list[WorkflowNode]
    edges: list[WorkflowEdge]
    variables: dict[str, str | list[str]] = Field(default_factory=dict)


# --- Workflow I/O ---


class WorkflowInput(BaseModel):
    definition: WorkflowDefinition
    inputs: dict[str, VariableValue] = Field(default_factory=dict)


class NodeResult(BaseModel):
    next_node_id: str | None  # None = workflow complete
    variables: dict[str, VariableValue]  # the full updated variable state


class WorkflowResult(BaseModel):
    final_variables: dict[str, VariableValue]


# Resolve forward references in ForEachNodeData (sub_nodes references WorkflowNode)
ForEachNodeData.model_rebuild()
