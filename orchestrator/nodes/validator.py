"""Schema validation node — validates DataFrame against expected schema."""
import logging
import pandas as pd
from typing import List

from orchestrator.state import PipelineState, PipelineStatus

logger = logging.getLogger(__name__)


EXPECTED_SCHEMA = {
    "order_id": "int64",
    "customer_id": "int64",
    "order_date": "object",
    "total_amount": "float64",
    "status": "object",
}


def run_validator(state: PipelineState) -> PipelineState:
    """Validate DataFrame schema against expected column types."""
    logger.info(f"[{state['run_id']}] Running schema validator.")
    state["status"] = PipelineStatus.VALIDATING

    df: pd.DataFrame = state.get("data")
    if df is None:
        state["validation_errors"].append("No data available for validation.")
        return state

    errors: List[str] = []

    # Check required columns exist
    for col, expected_dtype in EXPECTED_SCHEMA.items():
        if col not in df.columns:
            errors.append(f"Missing required column: '{col}'")
        else:
            actual_dtype = str(df[col].dtype)
            if not _dtypes_compatible(actual_dtype, expected_dtype):
                errors.append(
                    f"Column '{col}' expected dtype '{expected_dtype}', got '{actual_dtype}'."
                )

    # Check no completely empty columns
    for col in df.columns:
        if df[col].isna().all():
            errors.append(f"Column '{col}' is entirely null.")

    state["validation_errors"] = errors
    if errors:
        logger.warning(f"Validation found {len(errors)} error(s): {errors}")
    else:
        logger.info("Schema validation passed.")
    return state


def _dtypes_compatible(actual: str, expected: str) -> bool:
    """Check if dtypes are compatible (loose matching for numerics)."""
    if actual == expected:
        return True
    numeric_types = {"int64", "int32", "float64", "float32"}
    if actual in numeric_types and expected in numeric_types:
        return True
    return False
