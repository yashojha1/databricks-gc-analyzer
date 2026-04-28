"""Configuration management for Databricks GC Analyzer."""

import os
from dataclasses import dataclass
from typing import Optional


@dataclass
class Config:
    """Configuration for GC analysis."""

    # Databricks connection
    databricks_host: Optional[str] = None
    databricks_token: Optional[str] = None
    cluster_id: Optional[str] = None

    # Analysis parameters
    start_time: Optional[str] = None
    end_time: Optional[str] = None
    timezone: str = "EST"

    # GC detection thresholds
    critical_gc_threshold_ms: int = 5000  # 5 seconds
    warning_gc_threshold_ms: int = 2000  # 2 seconds

    # Output
    output_dir: str = "./gc-report"

    @classmethod
    def from_env(cls) -> "Config":
        """Load configuration from environment variables."""
        return cls(
            databricks_host=os.getenv("DATABRICKS_HOST"),
            databricks_token=os.getenv("DATABRICKS_TOKEN"),
            cluster_id=os.getenv("DATABRICKS_CLUSTER_ID"),
            start_time=os.getenv("ANALYSIS_START_TIME"),
            end_time=os.getenv("ANALYSIS_END_TIME"),
            timezone=os.getenv("ANALYSIS_TIMEZONE", "EST"),
            output_dir=os.getenv("GC_REPORT_OUTPUT_DIR", "./gc-report"),
        )

    def validate(self) -> list[str]:
        """Validate configuration and return list of errors."""
        errors = []
        if not self.databricks_host:
            errors.append("DATABRICKS_HOST environment variable is required")
        if not self.databricks_token:
            errors.append("DATABRICKS_TOKEN environment variable is required")
        if not self.cluster_id:
            errors.append("DATABRICKS_CLUSTER_ID environment variable is required")
        return errors


# GC log patterns to detect
GC_PATTERNS = {
    "full_gc": [
        r"GC pause \(G1 Old Generation\)",
        r"GC pause \(Full\)",
        r"StopTheWorld",
        r"System\.gc\(\)",
        r"Concurrent Mode Failure",
    ],
    "young_gc": [
        r"GC pause \(G1 Young Generation\)",
        r"Pause \(Young\)",
        r"GC pause \(Young\)",
    ],
    "memory_pressure": [
        r"Allocation Failure",
        r"Free memory before GC",
        r"Free memory after GC",
        r"Heap usage:",
        r"Memory pool.*exhausted",
    ],
    "driver_issues": [
        r"Driver is up but is not responsive",
        r"Driver heartbeat timeout",
        r"BlockManager stopped",
        r"ExecutorLost",
        r"Executor lost",
    ],
}

# Problematic code patterns in Spark
CODE_PATTERNS = {
    "collect_operations": [
        r"\.collect\(\)",
        r"\.toPandas\(\)",
        r"\.take\(\d+\)",
        r"\.first\(\)",
    ],
    "heavy_operations": [
        r"\.groupBy\(",
        r"\.agg\(",
        r"\.join\(",
        r"\.distinct\(\)",
        r"\.repartition\(",
        r"\.coalesce\(",
    ],
    "udf_patterns": [
        r"pandas_udf",
        r"udf\(",
        r"registerFunction",
    ],
}
