"""Pipeline state definition for LangGraph ETL orchestrator."""
from typing import TypedDict, List, Dict, Any, Optional
from enum import Enum


class PipelineStatus(str, Enum):
    PENDING = "pending"
    PROFILING = "profiling"
    VALIDATING = "validating"
    TRANSFORMING = "transforming"
    LOADING = "loading"
    ERROR = "error"
    COMPLETE = "complete"


class PipelineState(TypedDict):
    """Shared state passed between all pipeline nodes."""
    run_id: str
    source_path: str
    target_table: str
    status: str
    data: Optional[Any]                  # pandas DataFrame or dict
    profile: Dict[str, Any]             # profiling results
    validation_errors: List[str]         # schema validation errors
    transformation_log: List[str]        # applied transformations
    load_stats: Dict[str, Any]          # rows loaded, duration, etc.
    error_message: Optional[str]
    retry_count: int
    llm_suggested_fix: Optional[str]
    warnings: List[str]
