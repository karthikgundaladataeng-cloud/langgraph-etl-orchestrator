"""Error handler node — uses LLM to suggest fixes for pipeline failures."""
import logging
from orchestrator.state import PipelineState

logger = logging.getLogger(__name__)


def run_error_handler(state: PipelineState) -> PipelineState:
    """Analyse the pipeline error and use GPT-4o to suggest a remediation."""
    logger.warning(f"[{state['run_id']}] Error handler triggered. Error: {state.get('error_message')}")

    error = state.get("error_message", "Unknown error")
    validation_errors = state.get("validation_errors", [])
    profile = state.get("profile", {})

    context = _build_context(error, validation_errors, profile)
    suggested_fix = _get_llm_suggestion(context)

    state["llm_suggested_fix"] = suggested_fix
    state["retry_count"] = state.get("retry_count", 0) + 1

    logger.info(f"LLM suggested fix: {suggested_fix}")
    return state


def _build_context(error: str, validation_errors: list, profile: dict) -> str:
    """Build context string for LLM."""
    context_parts = [
        f"Pipeline error: {error}",
        f"Validation errors: {'; '.join(validation_errors) if validation_errors else 'None'}",
    ]
    if profile:
        context_parts.append(f"Row count: {profile.get('row_count', 'unknown')}")
        high_null_cols = [
            col for col, info in profile.get("columns", {}).items()
            if info.get("null_rate", 0) > 0.3
        ]
        if high_null_cols:
            context_parts.append(f"High null columns: {high_null_cols}")
    return "\n".join(context_parts)


def _get_llm_suggestion(context: str) -> str:
    """Call GPT-4o to get a plain-English fix suggestion."""
    try:
        from langchain_openai import ChatOpenAI
        from langchain.schema import HumanMessage, SystemMessage
        import os

        llm = ChatOpenAI(model="gpt-4o", temperature=0.0, api_key=os.environ.get("OPENAI_API_KEY", ""))
        messages = [
            SystemMessage(content=(
                "You are an ETL pipeline debugging assistant. "
                "Given a pipeline failure context, suggest a concise, actionable fix. "
                "Be specific. Return only the suggested fix in 1-3 sentences."
            )),
            HumanMessage(content=context),
        ]
        response = llm.invoke(messages)
        return response.content.strip()
    except Exception as e:
        logger.error(f"LLM suggestion failed: {e}")
        return f"Could not get LLM suggestion: {str(e)}"
