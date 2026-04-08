"""
LangGraph StateGraph for ETL orchestration.
Nodes: data_profiler → schema_validator → transformer → loader
Error path: error_handler with LLM-powered recovery and conditional retry.
"""
import logging
from typing import Literal

from langgraph.graph import StateGraph, END

from orchestrator.state import PipelineState, PipelineStatus
from orchestrator.nodes.profiler import run_profiler
from orchestrator.nodes.validator import run_validator
from orchestrator.nodes.transformer import run_transformer
from orchestrator.nodes.loader import run_loader
from orchestrator.nodes.error_handler import run_error_handler

logger = logging.getLogger(__name__)

MAX_RETRIES = 3


def should_continue_after_validation(state: PipelineState) -> Literal["transform", "error_handler"]:
    """Route to transformer if validation passes, else to error handler."""
    if state.get("validation_errors"):
        logger.warning(f"Validation failed: {state['validation_errors']}")
        return "error_handler"
    return "transform"


def should_retry_or_fail(state: PipelineState) -> Literal["profiler", "end"]:
    """After error handler, decide whether to retry the pipeline."""
    retry_count = state.get("retry_count", 0)
    if retry_count < MAX_RETRIES and state.get("llm_suggested_fix"):
        logger.info(f"Retrying pipeline (attempt {retry_count + 1}/{MAX_RETRIES})")
        return "profiler"
    logger.error("Max retries exceeded or no fix available — terminating pipeline.")
    return "end"


def should_continue_after_load(state: PipelineState) -> Literal["end", "error_handler"]:
    """Route to end if load succeeded, error handler otherwise."""
    if state.get("error_message") and "load" in state.get("error_message", ""):
        return "error_handler"
    return "end"


def build_etl_graph() -> StateGraph:
    """Construct and compile the ETL LangGraph pipeline."""
    graph = StateGraph(PipelineState)

    # Add nodes
    graph.add_node("profiler", run_profiler)
    graph.add_node("validator", run_validator)
    graph.add_node("transformer", run_transformer)
    graph.add_node("loader", run_loader)
    graph.add_node("error_handler", run_error_handler)

    # Entry point
    graph.set_entry_point("profiler")

    # Linear happy path: profiler → validator
    graph.add_edge("profiler", "validator")

    # Conditional: validator → transformer OR error_handler
    graph.add_conditional_edges(
        "validator",
        should_continue_after_validation,
        {"transform": "transformer", "error_handler": "error_handler"},
    )

    # transformer → loader
    graph.add_edge("transformer", "loader")

    # loader → end or error_handler
    graph.add_conditional_edges(
        "loader",
        should_continue_after_load,
        {"end": END, "error_handler": "error_handler"},
    )

    # error_handler → retry (profiler) or end
    graph.add_conditional_edges(
        "error_handler",
        should_retry_or_fail,
        {"profiler": "profiler", "end": END},
    )

    return graph.compile()


def run_pipeline(source_path: str, target_table: str, run_id: str = "run-001") -> PipelineState:
    """Execute the ETL pipeline for a given source and target."""
    app = build_etl_graph()
    initial_state: PipelineState = {
        "run_id": run_id,
        "source_path": source_path,
        "target_table": target_table,
        "status": PipelineStatus.PENDING,
        "data": None,
        "profile": {},
        "validation_errors": [],
        "transformation_log": [],
        "load_stats": {},
        "error_message": None,
        "retry_count": 0,
        "llm_suggested_fix": None,
        "warnings": [],
    }
    final_state = app.invoke(initial_state)
    return final_state
