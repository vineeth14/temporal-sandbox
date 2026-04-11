"""
Tests for workflow behavior: ForEach node and end-to-end integration.

These tests use Temporal's test environment to run actual workflows
against local HTTP fixtures.
"""

import http.server
import threading
import urllib.parse

import pytest
import pytest_asyncio
from temporalio.client import Client, WorkflowFailureError
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from src.activities import (
    execute_conditional_node,
    execute_output_node,
    execute_send_email_node,
    execute_web_node,
)
from src.types import (
    ForEachNode,
    ForEachNodeData,
    OpenAction,
    ScrapeAction,
    ScrapeAllAction,
    WebNode,
    WebNodeData,
    WorkflowDefinition,
    WorkflowEdge,
    WorkflowInput,
)
from src.workflow import ExecuteWorkflow


# --- Test HTTP server ---

MAIN_HTML = """<html><body>
  <table><tbody>
    <tr>
      <td class="invoice">INV-001</td>
      <td class="customer">Acme Corp.</td>
      <td class="amount">12450.00</td>
    </tr>
    <tr>
      <td class="invoice">INV-002</td>
      <td class="customer">Globex Inc.</td>
      <td class="amount">3200.00</td>
    </tr>
    <tr>
      <td class="invoice">INV-003</td>
      <td class="customer">Initech LLC</td>
      <td class="amount">8750.00</td>
    </tr>
  </tbody></table>
</body></html>"""


class _Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        # Per-item route: returns 500 for BAD items, 200 with item name otherwise
        if self.path.startswith("/item/BAD"):
            self.send_response(500)
            self.send_header("Content-Type", "text/html")
            self.end_headers()
            self.wfile.write(b"Internal Server Error")
            return
        if self.path.startswith("/item/"):
            item_id = self.path.split("/item/")[1]
            html = f"<html><body><span class='name'>{item_id}</span></body></html>"
            self.send_response(200)
            self.send_header("Content-Type", "text/html")
            self.end_headers()
            self.wfile.write(html.encode())
            return
        # Default: main page with 3 invoice rows
        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.end_headers()
        self.wfile.write(MAIN_HTML.encode())

    def log_message(self, format, *args):
        pass


@pytest.fixture(scope="module")
def base_url():
    server = http.server.HTTPServer(("127.0.0.1", 0), _Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{port}"
    server.shutdown()


@pytest_asyncio.fixture
async def env():
    async with await WorkflowEnvironment.start_local(
        data_converter=pydantic_data_converter,
    ) as env:
        yield env


ACTIVITIES = [
    execute_web_node,
    execute_conditional_node,
    execute_send_email_node,
    execute_output_node,
]


async def run_workflow(env, base_url, definition, workflow_id="test"):
    """Helper: start a worker and execute a workflow definition."""
    async with Worker(
        env.client,
        task_queue="test-foreach",
        workflows=[ExecuteWorkflow],
        activities=ACTIVITIES,
    ):
        return await env.client.execute_workflow(
            ExecuteWorkflow.run,
            WorkflowInput(definition=definition, inputs={"baseUrl": base_url}),
            id=workflow_id,
            task_queue="test-foreach",
        )


# --- Test workflow definitions ---


def make_scrape_foreach_definition(parallel=False, on_error="fail"):
    """ForEach that scrapes per-row customer and amount from the main page."""
    return WorkflowDefinition(
        nodes=[
            WebNode(id="scrape-list", data=WebNodeData(actions=[
                OpenAction(id="a1", url="{{baseUrl}}"),
                ScrapeAllAction(
                    id="a2",
                    xpath='//tbody/tr/td[@class="invoice"]',
                    variable="invoiceNumbers",
                ),
            ])),
            ForEachNode(id="process", data=ForEachNodeData(
                iterator_variable="invoiceNumbers",
                item_variable="invoiceNumber",
                index_variable="invoiceIndex",
                result_variable="results",
                collected_variables=["customer", "amount"],
                parallel=parallel,
                on_error=on_error,
                sub_nodes=[
                    WebNode(id="detail", data=WebNodeData(actions=[
                        OpenAction(id="a3", url="{{baseUrl}}"),
                        ScrapeAction(
                            id="a4",
                            xpath='//tbody/tr[{{invoiceIndex}}]/td[@class="customer"]',
                            variable="customer",
                        ),
                        ScrapeAction(
                            id="a5",
                            xpath='//tbody/tr[{{invoiceIndex}}]/td[@class="amount"]',
                            variable="amount",
                        ),
                    ])),
                ],
                sub_edges=[],
            )),
        ],
        edges=[
            WorkflowEdge(id="e1", source="scrape-list", target="process"),
        ],
    )


def make_error_foreach_definition(on_error="fail"):
    """ForEach over items including a BAD item that triggers a 500 error."""
    return WorkflowDefinition(
        variables={"items": ["INV-001", "BAD-001", "INV-003"]},
        nodes=[
            ForEachNode(id="process", data=ForEachNodeData(
                iterator_variable="items",
                item_variable="itemId",
                index_variable="itemIndex",
                result_variable="results",
                collected_variables=["itemName"],
                on_error=on_error,
                sub_nodes=[
                    WebNode(id="fetch", data=WebNodeData(actions=[
                        OpenAction(id="a1", url="{{baseUrl}}/item/{{itemId}}"),
                        ScrapeAction(
                            id="a2",
                            xpath="//span[@class='name']",
                            variable="itemName",
                        ),
                    ])),
                ],
                sub_edges=[],
            )),
        ],
        edges=[],
    )


# --- Tests ---


class TestForEachSequential:
    @pytest.mark.asyncio
    async def test_iterates_and_collects_results(self, env, base_url):
        definition = make_scrape_foreach_definition(parallel=False)
        result = await run_workflow(env, base_url, definition, "test-seq")

        assert result.final_variables["results"] == [
            {"customer": "Acme Corp.", "amount": "12450.00"},
            {"customer": "Globex Inc.", "amount": "3200.00"},
            {"customer": "Initech LLC", "amount": "8750.00"},
        ]

    @pytest.mark.asyncio
    async def test_preserves_parent_variables(self, env, base_url):
        definition = make_scrape_foreach_definition(parallel=False)
        result = await run_workflow(env, base_url, definition, "test-seq-vars")

        # Parent variables should still be present after ForEach
        assert result.final_variables["invoiceNumbers"] == [
            "INV-001", "INV-002", "INV-003",
        ]


class TestForEachParallel:
    @pytest.mark.asyncio
    async def test_parallel_produces_same_results(self, env, base_url):
        definition = make_scrape_foreach_definition(parallel=True)
        result = await run_workflow(env, base_url, definition, "test-par")

        assert result.final_variables["results"] == [
            {"customer": "Acme Corp.", "amount": "12450.00"},
            {"customer": "Globex Inc.", "amount": "3200.00"},
            {"customer": "Initech LLC", "amount": "8750.00"},
        ]


class TestForEachFailFast:
    @pytest.mark.asyncio
    async def test_fail_fast_raises_workflow_error(self, env, base_url):
        definition = make_error_foreach_definition(on_error="fail")

        with pytest.raises(WorkflowFailureError):
            await run_workflow(env, base_url, definition, "test-fail")


class TestForEachContinue:
    @pytest.mark.asyncio
    async def test_continue_collects_successes_and_errors(self, env, base_url):
        definition = make_error_foreach_definition(on_error="continue")
        result = await run_workflow(env, base_url, definition, "test-continue")

        results = result.final_variables["results"]
        assert len(results) == 3

        # First item succeeded
        assert results[0] == {"itemName": "INV-001"}

        # Second item failed — has error, node, and item fields
        assert "error" in results[1]
        assert results[1]["node"] == "fetch"
        assert results[1]["item"] == "BAD-001"

        # Third item succeeded
        assert results[2] == {"itemName": "INV-003"}


# ===========================================================================
# Integration test — full invoice export workflow with ForEach
# ===========================================================================

# Invoices served by the integration fixture. Criticality is determined by the
# LLM mock: amount > $5000 OR days > 60 → critical ("yes").
INTEGRATION_INVOICES = [
    {
        "id": "INV-001", "amount": "12450.00", "dueDate": "2024-12-01",
        "daysOverdue": "75", "customerName": "Acme Corp.",
        "contactEmail": "billing@acmecorp.com",
    },
    {
        "id": "INV-002", "amount": "3200.00", "dueDate": "2025-01-05",
        "daysOverdue": "30", "customerName": "Globex Inc.",
        "contactEmail": "accounts@globex.com",
    },
    {
        "id": "INV-003", "amount": "8750.00", "dueDate": "2025-01-10",
        "daysOverdue": "90", "customerName": "Initech LLC",
        "contactEmail": "payables@initech.com",
    },
]


def _invoicehub_list_html():
    """Generate HTML matching InvoiceHub's list page structure."""
    rows = ""
    for inv in INTEGRATION_INVOICES:
        rows += (
            f'<tr>'
            f'<td><a href="/invoices/{inv["id"]}">{inv["id"]}</a></td>'
            f'<td>{inv["amount"]}</td>'
            f'<td>{inv["dueDate"]}</td>'
            f'<td>{inv["daysOverdue"]}</td>'
            f'</tr>\n'
        )
    return f"""<html><body>
  <h1>Overdue Invoices</h1>
  <table><thead>
    <tr><th>Invoice #</th><th>Amount</th><th>Due Date</th><th>Days Overdue</th></tr>
  </thead><tbody>
    {rows}
  </tbody></table>
</body></html>"""


def _invoicehub_detail_html(inv):
    """Generate HTML matching InvoiceHub's detail page structure."""
    return f"""<html><body>
  <div class="invoice-card">
    <h1>{inv["id"]}</h1>
    <div class="value customer-name">{inv["customerName"]}</div>
    <div class="value customer-email">{inv["contactEmail"]}</div>
    <div class="value invoice-amount">${inv["amount"]}</div>
  </div>
</body></html>"""


LOGIN_HTML = """<html><body>
  <form action="/invoices" method="post">
    <input type="text" name="username" />
    <input type="password" name="password" />
    <button type="submit">Sign In</button>
  </form>
</body></html>"""


class _InvoiceHubHandler(http.server.BaseHTTPRequestHandler):
    """Minimal InvoiceHub mock serving login, list, and detail pages."""

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)

        # Detail page: /invoices/INV-001
        if parsed.path.startswith("/invoices/"):
            inv_id = parsed.path.split("/invoices/")[1]
            inv = next((i for i in INTEGRATION_INVOICES if i["id"] == inv_id), None)
            if inv:
                self._respond(200, _invoicehub_detail_html(inv))
            else:
                self._respond(404, "Not found")
            return

        # List page: /invoices or /invoices?status=overdue
        if parsed.path == "/invoices":
            self._respond(200, _invoicehub_list_html())
            return

        # Login page: /
        self._respond(200, LOGIN_HTML)

    def _respond(self, status, body):
        self.send_response(status)
        self.send_header("Content-Type", "text/html")
        self.end_headers()
        self.wfile.write(body.encode())

    def log_message(self, format, *args):
        pass


@pytest.fixture(scope="module")
def invoicehub_url():
    server = http.server.HTTPServer(("127.0.0.1", 0), _InvoiceHubHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{port}"
    server.shutdown()


class TestInvoiceExportIntegration:
    """End-to-end test of the full invoice export workflow with ForEach."""

    @pytest.mark.asyncio
    async def test_processes_all_invoices(self, env, invoicehub_url):
        from src.workflow_definition import INVOICE_EXPORT_WORKFLOW

        # Override invoicehubUrl to point at our test fixture
        definition = INVOICE_EXPORT_WORKFLOW.model_copy(
            update={"variables": {**INVOICE_EXPORT_WORKFLOW.variables, "invoicehubUrl": invoicehub_url}}
        )

        async with Worker(
            env.client,
            task_queue="test-integration",
            workflows=[ExecuteWorkflow],
            activities=ACTIVITIES,
        ):
            result = await env.client.execute_workflow(
                ExecuteWorkflow.run,
                WorkflowInput(definition=definition),
                id="test-invoice-export",
                task_queue="test-integration",
            )

        variables = result.final_variables

        # All 3 invoices should be in the results
        invoice_results = variables["invoiceResults"]
        assert len(invoice_results) == 3

        # INV-001: $12,450, 75 days → critical
        assert invoice_results[0]["invoiceNumber"] == "INV-001"
        assert invoice_results[0]["customerName"] == "Acme Corp."
        assert invoice_results[0]["contactEmail"] == "billing@acmecorp.com"
        assert invoice_results[0]["invoiceAmount"] == "12450.00"
        assert invoice_results[0]["daysOverdue"] == "75"
        assert invoice_results[0]["notified"] == "yes"

        # INV-002: $3,200, 30 days → not critical
        assert invoice_results[1]["invoiceNumber"] == "INV-002"
        assert invoice_results[1]["customerName"] == "Globex Inc."
        assert invoice_results[1]["notified"] == "no"

        # INV-003: $8,750, 90 days → critical
        assert invoice_results[2]["invoiceNumber"] == "INV-003"
        assert invoice_results[2]["customerName"] == "Initech LLC"
        assert invoice_results[2]["notified"] == "yes"

        # CSV output should have all 3 rows
        csv = variables["output"]
        lines = csv.strip().split("\n")
        assert lines[0] == "Invoice Number,Customer,Contact Email,Amount,Days Overdue,Notified"
        assert len(lines) == 4  # header + 3 data rows
        assert "INV-001" in lines[1]
        assert "INV-002" in lines[2]
        assert "INV-003" in lines[3]
