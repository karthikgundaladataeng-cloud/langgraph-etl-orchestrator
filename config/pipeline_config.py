"""Pipeline configuration settings."""
from dataclasses import dataclass, field
from typing import List, Dict


@dataclass
class PipelineConfig:
    source_path: str = ""
    target_table: str = ""
    max_retries: int = 3
    null_threshold: float = 0.5       # warn if null rate exceeds this
    batch_size: int = 100_000
    parallelism: int = 4
    enable_llm_recovery: bool = True
    target_type: str = "snowflake"    # "snowflake" or "s3"
    required_columns: List[str] = field(default_factory=lambda: [
        "order_id", "customer_id", "order_date", "total_amount", "status"
    ])
    business_rules: Dict[str, str] = field(default_factory=lambda: {
        "status": "uppercase",
        "order_date": "parse_datetime",
        "total_amount": "clamp_negative_to_zero",
    })
