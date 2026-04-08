"""Tests for ETL pipeline nodes."""
import pytest
import pandas as pd
from orchestrator.nodes.profiler import run_profiler
from orchestrator.nodes.validator import run_validator
from orchestrator.nodes.transformer import run_transformer
from orchestrator.state import PipelineStatus


def make_state(**overrides):
    base = {
        "run_id": "test-001",
        "source_path": "",
        "target_table": "orders_test",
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
    base.update(overrides)
    return base


@pytest.fixture
def sample_df():
    return pd.DataFrame({
        "order_id": [1, 2, 3],
        "customer_id": [10, 20, 30],
        "order_date": ["2024-01-01", "2024-01-02", "2024-01-03"],
        "total_amount": [100.0, -50.0, 200.0],
        "status": ["active", "pending", "Active"],
    })


class TestProfiler:
    def test_profiler_sets_profile(self, sample_df, tmp_path):
        csv_path = tmp_path / "orders.csv"
        sample_df.to_csv(csv_path, index=False)
        state = make_state(source_path=str(csv_path))
        result = run_profiler(state)
        assert result["profile"]["row_count"] == 3
        assert "order_id" in result["profile"]["columns"]

    def test_profiler_error_on_missing_file(self):
        state = make_state(source_path="/nonexistent/file.csv")
        result = run_profiler(state)
        assert result["error_message"] is not None


class TestValidator:
    def test_valid_df_no_errors(self, sample_df):
        state = make_state(data=sample_df)
        result = run_validator(state)
        assert result["validation_errors"] == []

    def test_missing_column_triggers_error(self, sample_df):
        df = sample_df.drop(columns=["order_id"])
        state = make_state(data=df)
        result = run_validator(state)
        assert any("order_id" in e for e in result["validation_errors"])


class TestTransformer:
    def test_status_uppercased(self, sample_df):
        state = make_state(data=sample_df)
        result = run_transformer(state)
        assert all(v == v.upper() for v in result["data"]["status"])

    def test_negative_amounts_clamped(self, sample_df):
        state = make_state(data=sample_df)
        result = run_transformer(state)
        assert (result["data"]["total_amount"] >= 0).all()

    def test_load_ts_added(self, sample_df):
        state = make_state(data=sample_df)
        result = run_transformer(state)
        assert "_load_ts" in result["data"].columns
