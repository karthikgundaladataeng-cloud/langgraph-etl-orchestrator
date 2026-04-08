"""Data profiling node — computes null rates, type checks, row counts."""
import logging
import pandas as pd
from typing import Any, Dict

from orchestrator.state import PipelineState, PipelineStatus

logger = logging.getLogger(__name__)


def run_profiler(state: PipelineState) -> PipelineState:
    """Profile the source data and populate state['profile']."""
    logger.info(f"[{state['run_id']}] Starting data profiler on: {state['source_path']}")
    state["status"] = PipelineStatus.PROFILING

    try:
        df = _load_data(state["source_path"])
        state["data"] = df

        profile: Dict[str, Any] = {
            "row_count": len(df),
            "column_count": len(df.columns),
            "columns": {},
        }

        for col in df.columns:
            null_count = int(df[col].isna().sum())
            null_rate = null_count / len(df) if len(df) > 0 else 0.0
            profile["columns"][col] = {
                "dtype": str(df[col].dtype),
                "null_count": null_count,
                "null_rate": round(null_rate, 4),
                "unique_count": int(df[col].nunique()),
                "sample_values": df[col].dropna().head(3).tolist(),
            }
            if null_rate > 0.5:
                state["warnings"].append(f"Column '{col}' has {null_rate:.1%} null rate.")

        state["profile"] = profile
        logger.info(f"Profiled {profile['row_count']} rows × {profile['column_count']} columns.")
        return state

    except Exception as e:
        logger.error(f"Profiler failed: {e}")
        state["status"] = PipelineStatus.ERROR
        state["error_message"] = f"Profiler error: {str(e)}"
        return state


def _load_data(source_path: str) -> pd.DataFrame:
    """Load data from CSV, Parquet, or JSON based on file extension."""
    if source_path.endswith(".csv"):
        return pd.read_csv(source_path)
    elif source_path.endswith(".parquet"):
        return pd.read_parquet(source_path)
    elif source_path.endswith(".json"):
        return pd.read_json(source_path)
    else:
        raise ValueError(f"Unsupported file format: {source_path}")
