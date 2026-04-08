# langgraph-etl-orchestrator

Agentic ETL pipeline orchestration using LangGraph — multi-step data validation, transformation, and loading with autonomous LLM-powered error recovery.

**Stack:** LangGraph · LangChain · GPT-4o · Pandas · Snowflake · S3

## Pipeline Architecture

```
[Source Data]
     |
  profiler          ← data profiling: null rates, type checks, row counts
     |
  validator         ← schema validation: required columns, type compatibility
     |
  [pass/fail]
  /        \
transformer  error_handler  ← LLM suggests fix, retries up to 3 times
     |
  loader            ← writes to Snowflake or S3 (Parquet)
     |
  [END]
```

## Nodes

| Node | Responsibility |
|------|---------------|
| `profiler` | Loads data, computes null rates, unique counts, sample values |
| `validator` | Checks required columns and dtype compatibility |
| `transformer` | Applies business rules: normalise, parse dates, clamp negatives |
| `loader` | Batch writes to Snowflake or S3 with retry |
| `error_handler` | Calls GPT-4o for plain-English fix suggestion, increments retry counter |

## Quick Start

```bash
pip install -r requirements.txt
export OPENAI_API_KEY=your-key

python -c "
from orchestrator.graph import run_pipeline
result = run_pipeline('data/orders.csv', 'ORDERS_STAGING')
print(result['load_stats'])
"
```
