from langgraph.graph import END, StateGraph

from app.workflow.nodes import (
    aggregate_window,
    apply_rules,
    fetch_context,
    output_digest,
    parse_message,
    request_review,
)
from app.workflow.state import WorkflowState


def create_workflow() -> StateGraph[WorkflowState]:
    workflow_graph = StateGraph(WorkflowState)

    workflow_graph.add_node("parse_message", parse_message)
    workflow_graph.add_node("fetch_context", fetch_context)
    workflow_graph.add_node("apply_rules", apply_rules)
    workflow_graph.add_node("request_review", request_review)
    workflow_graph.add_node("aggregate_window", aggregate_window)
    workflow_graph.add_node("output_digest", output_digest)

    workflow_graph.set_entry_point("parse_message")
    workflow_graph.add_edge("parse_message", "fetch_context")
    workflow_graph.add_edge("fetch_context", "apply_rules")
    workflow_graph.add_edge("apply_rules", "request_review")
    workflow_graph.add_edge("request_review", "aggregate_window")

    workflow_graph.add_conditional_edges(
        "aggregate_window",
        lambda state: "output_digest" if state.get("window_ready") else END,
        {
            "output_digest": "output_digest",
            END: END,
        },
    )
    workflow_graph.add_edge("output_digest", END)

    return workflow_graph


workflow_app = create_workflow().compile()
