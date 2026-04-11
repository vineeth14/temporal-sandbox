"""
Invoice Export Workflow

Logs into InvoiceHub, scrapes ALL overdue invoices from the list page,
then for EACH invoice: scrapes detail, checks criticality, sends email if critical.
Outputs a CSV of all invoice results.

Graph:
  [login] -> [scrape-list] -> [forEach(invoiceNumbers)] -> [output-csv]

  Sub-graph (per invoice):
    [scrape-detail] -> [check-critical] -> (yes) -> [send-email]
                                        -> (no)  -> (end)
"""

from src.types import (
    ClickAction,
    ConditionalNode,
    ConditionalNodeData,
    ForEachNode,
    ForEachNodeData,
    InputAction,
    OpenAction,
    OutputNode,
    OutputNodeData,
    ScrapeAction,
    ScrapeAllAction,
    SendEmailNode,
    SendEmailNodeData,
    WebNode,
    WebNodeData,
    WorkflowDefinition,
    WorkflowEdge,
)

INVOICE_EXPORT_WORKFLOW = WorkflowDefinition(
    variables={
        "invoicehubUrl": "http://localhost:3000",
        "username": "admin",
        "password": "admin123",
    },
    nodes=[
        WebNode(
            id="login",
            data=WebNodeData(actions=[
                OpenAction(id="a1", url="{{invoicehubUrl}}/"),
                InputAction(id="a2", xpath="//input[@name='username']", value="{{username}}"),
                InputAction(id="a3", xpath="//input[@name='password']", value="{{password}}"),
                ClickAction(id="a4", xpath="//button[@type='submit']"),
            ]),
        ),
        WebNode(
            id="scrape-list",
            data=WebNodeData(actions=[
                OpenAction(id="a5", url="{{invoicehubUrl}}/invoices?status=overdue"),
                ScrapeAllAction(id="a6", xpath="//tbody/tr/td[1]", variable="invoiceNumbers"),
            ]),
        ),
        ForEachNode(
            id="process-invoices",
            data=ForEachNodeData(
                iterator_variable="invoiceNumbers",
                item_variable="invoiceNumber",
                index_variable="invoiceIndex",
                result_variable="invoiceResults",
                collected_variables=[
                    "invoiceNumber",
                    "customerName",
                    "contactEmail",
                    "invoiceAmount",
                    "daysOverdue",
                    "notified",
                ],
                sub_nodes=[
                    WebNode(
                        id="scrape-detail",
                        data=WebNodeData(actions=[
                            OpenAction(id="a7", url="{{invoicehubUrl}}/invoices?status=overdue"),
                            ScrapeAction(id="a8", xpath="//tbody/tr[{{invoiceIndex}}]/td[2]", variable="invoiceAmount"),
                            ScrapeAction(id="a9", xpath="//tbody/tr[{{invoiceIndex}}]/td[4]", variable="daysOverdue"),
                            ClickAction(id="a10", xpath="//tbody/tr[{{invoiceIndex}}]/td[1]/a"),
                            ScrapeAction(id="a11", xpath="//div[contains(@class,'customer-name')]", variable="customerName"),
                            ScrapeAction(id="a12", xpath="//div[contains(@class,'customer-email')]", variable="contactEmail"),
                        ]),
                    ),
                    ConditionalNode(
                        id="check-critical",
                        data=ConditionalNodeData(
                            prompt="Is this invoice critical enough to escalate? The invoice amount is {{invoiceAmount}} and it is {{daysOverdue}} days overdue. Consider it critical if the amount exceeds $5,000 or it is more than 60 days overdue.",
                            output_variable="notified",
                        ),
                    ),
                    SendEmailNode(
                        id="send-email",
                        data=SendEmailNodeData(
                            to="{{contactEmail}}",
                            subject="Overdue Invoice",
                            body="Dear {{customerName}}, your invoice for {{invoiceAmount}} is {{daysOverdue}} days overdue. Please remit payment immediately.",
                        ),
                    ),
                ],
                sub_edges=[
                    WorkflowEdge(id="se1", source="scrape-detail", target="check-critical"),
                    WorkflowEdge(id="se2", source="check-critical", target="send-email", branch_handle="yes"),
                    # "no" branch has no edge — sub-graph ends, invoice just wasn't critical
                ],
            ),
        ),
        OutputNode(
            id="output-csv",
            data=OutputNodeData(
                format="csv",
                columns=["Invoice Number", "Customer", "Contact Email", "Amount", "Days Overdue", "Notified"],
                output="output",
                source_variable="invoiceResults",
                field_mapping={
                    "Invoice Number": "invoiceNumber",
                    "Customer": "customerName",
                    "Contact Email": "contactEmail",
                    "Amount": "invoiceAmount",
                    "Days Overdue": "daysOverdue",
                    "Notified": "notified",
                },
            ),
        ),
    ],
    edges=[
        WorkflowEdge(id="e1", source="login", target="scrape-list"),
        WorkflowEdge(id="e2", source="scrape-list", target="process-invoices"),
        WorkflowEdge(id="e3", source="process-invoices", target="output-csv"),
    ],
)
