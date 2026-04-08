"""Transformation node — applies business rules to the ingested data."""
import logging
import pandas as pd
from typing import List

from orchestrator.state import PipelineState, PipelineStatus

logger = logging.getLogger(__name__)


def run_transformer(state: PipelineState) -> PipelineState:
    """Apply business rule transformations to the DataFrame."""
    logger.info(f"[{state['run_id']}] Running transformer.")
    state["status"] = PipelineStatus.TRANSFORMING

    df: pd.DataFrame = state.get("data")
    if df is None:
        state["error_message"] = "No data to transform."
        return state

    log: List[str] = []

    # Rule 1: Normalise status to uppercase
    if "status" in df.columns:
        df["status"] = df["status"].str.upper().str.strip()
        log.append("Normalised 'status' column to uppercase.")

    # Rule 2: Parse order_date to datetime
    if "order_date" in df.columns:
        df["order_date"] = pd.to_datetime(df["order_date"], errors="coerce")
        invalid_dates = df["order_date"].isna().sum()
        if invalid_dates > 0:
            state["warnings"].append(f"{invalid_dates} rows had unparseable order_date values.")
        log.append("Parsed 'order_date' to datetime.")

    # Rule 3: Clamp negative total_amount to 0
    if "total_amount" in df.columns:
        neg_count = (df["total_amount"] < 0).sum()
        if neg_count > 0:
            df["total_amount"] = df["total_amount"].clip(lower=0.0)
            log.append(f"Clamped {neg_count} negative 'total_amount' values to 0.")

    # Rule 4: Drop exact duplicates
    before = len(df)
    df = df.drop_duplicates()
    removed = before - len(df)
    if removed > 0:
        log.append(f"Removed {removed} duplicate rows.")

    # Rule 5: Add load timestamp
    df["_load_ts"] = pd.Timestamp.utcnow()
    log.append("Added '_load_ts' audit column.")

    state["data"] = df
    state["transformation_log"] = log
    logger.info(f"Transformation complete. {len(log)} rules applied.")
    return state
