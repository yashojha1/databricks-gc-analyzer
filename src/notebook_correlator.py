"""Notebook correlation module for Databricks GC Analyzer.

Correlates GC events with notebook execution, identifies problematic
code patterns, and estimates data volumes being processed.
"""

import logging
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Optional

from ..config import CODE_PATTERNS, Config
from .gc_detector import GCEvent, Severity
from .event_log_parser import SparkJob, SparkStage

logger = logging.getLogger(__name__)


@dataclass
class CodeIssue:
    """Represents a potentially problematic code pattern."""

    notebook_path: str
    command_id: Optional[str]
    pattern_type: str
    pattern_match: str
    line_number: Optional[int] = None
    code_snippet: Optional[str] = None
    severity: str = "warning"
    recommendation: Optional[str] = None
    data_context: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Convert to dictionary."""
        return {
            "notebook_path": self.notebook_path,
            "command_id": self.command_id,
            "pattern_type": self.pattern_type,
            "pattern_match": self.pattern_match,
            "line_number": self.line_number,
            "code_snippet": self.code_snippet,
            "severity": self.severity,
            "recommendation": self.recommendation,
            "data_context": self.data_context,
        }


@dataclass
class GCEventCorrelation:
    """Correlation data for a GC event."""

    gc_event: GCEvent
    running_notebooks: list[dict[str, Any]] = field(default_factory=list)
    running_jobs: list[SparkJob] = field(default_factory=list)
    running_stages: list[SparkStage] = field(default_factory=list)
    code_issues: list[CodeIssue] = field(default_factory=list)
    data_metrics: dict[str, Any] = field(default_factory=dict)
    likely_cause: Optional[str] = None
    recommendations: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Convert to dictionary."""
        return {
            "gc_event": self.gc_event.to_dict(),
            "running_notebooks": self.running_notebooks,
            "running_jobs": [j.to_dict() for j in self.running_jobs],
            "running_stages": [s.to_dict() for s in self.running_stages],
            "code_issues": [ci.to_dict() for ci in self.code_issues],
            "data_metrics": self.data_metrics,
            "likely_cause": self.likely_cause,
            "recommendations": self.recommendations,
        }


class NotebookCorrelator:
    """Correlates GC events with notebook execution."""

    def __init__(self, config: Config):
        """Initialize correlator.

        Args:
            config: Configuration object
        """
        self.config = config
        self.notebook_cache: dict[str, str] = {}
        self.code_patterns_compiled = self._compile_code_patterns()

        # Recommendations for problematic patterns
        self.recommendations_map = {
            "collect_operations": {
                "collect()": "Use .take(n) for sampling or .toLocalIterator() for iteration. Avoid bringing entire dataset to driver.",
                "toPandas()": "Use Spark DataFrame operations or sample with .limit(n).toPandas() for exploration.",
                "take()": "Ensure take(n) uses small n. For large datasets, use sampling or write to storage.",
                "first()": "Consider if you really need just the first row. If exploring, use with .filter() first.",
            },
            "heavy_operations": {
                "groupBy()": "Add .repartition() before large groupBy operations. Consider bucketing for repeated operations.",
                "agg()": "Ensure aggregation keys are well-distributed. Check for data skew.",
                "join()": "Use broadcast join for small tables: broadcast(small_df). Check join key distribution.",
                "distinct()": "Consider approximate_distinct() for large datasets. Add repartition before.",
                "repartition()": "Ensure partition count matches cluster cores. Too few = skew, too many = overhead.",
                "coalesce()": "Use coalesce() only for reducing partitions without shuffle. Use repartition() for increasing.",
            },
            "udf_patterns": {
                "pandas_udf": "Use vectorized pandas UDFs. Ensure batch size is appropriate. Consider native Spark functions.",
                "udf()": "Replace Python UDFs with Spark SQL functions when possible. UDFs prevent Catalyst optimization.",
                "registerFunction": "Prefer built-in Spark functions. Custom functions add serialization overhead.",
            },
        }

    def _compile_code_patterns(self) -> dict[str, list[re.Pattern]]:
        """Compile code pattern regexes."""
        compiled = {}
        for category, patterns in CODE_PATTERNS.items():
            compiled[category] = [re.compile(p) for p in patterns]
        return compiled

    def correlate_with_spark_events(
        self,
        gc_events: list[GCEvent],
        spark_jobs: dict[int, SparkJob],
        spark_stages: dict[int, SparkStage],
    ) -> list[GCEventCorrelation]:
        """Correlate GC events with Spark job/stage data.

        Args:
            gc_events: List of GC events
            spark_jobs: Dict of Spark jobs by ID
            spark_stages: Dict of Spark stages by ID

        Returns:
            List of correlations
        """
        correlations = []

        for gc_event in gc_events:
            correlation = GCEventCorrelation(gc_event=gc_event)

            gc_time = gc_event.timestamp

            # Find running jobs at GC time
            for job in spark_jobs.values():
                if job.start_time <= gc_time:
                    if job.end_time is None or job.end_time > gc_time:
                        correlation.running_jobs.append(job)

                        # Add notebook info
                        if job.notebook_path:
                            notebook_info = {
                                "path": job.notebook_path,
                                "command_id": job.command_id,
                                "job_id": job.job_id,
                                "description": job.description,
                            }
                            if notebook_info not in correlation.running_notebooks:
                                correlation.running_notebooks.append(notebook_info)

            # Find running stages at GC time
            for stage in spark_stages.values():
                if stage.start_time and stage.start_time <= gc_time:
                    if stage.end_time is None or stage.end_time > gc_time:
                        correlation.running_stages.append(stage)

            # Calculate data metrics
            total_input = sum(s.input_bytes for s in correlation.running_stages)
            total_shuffle_read = sum(s.shuffle_read_bytes for s in correlation.running_stages)
            total_shuffle_write = sum(s.shuffle_write_bytes for s in correlation.running_stages)
            total_spill = sum(s.spill_bytes for s in correlation.running_stages)

            correlation.data_metrics = {
                "total_input_bytes": total_input,
                "total_shuffle_read_bytes": total_shuffle_read,
                "total_shuffle_write_bytes": total_shuffle_write,
                "total_spill_bytes": total_spill,
                "num_running_jobs": len(correlation.running_jobs),
                "num_running_stages": len(correlation.running_stages),
            }

            # Determine likely cause
            correlation.likely_cause = self._determine_likely_cause(
                gc_event, correlation.running_stages, correlation.data_metrics
            )

            # Generate recommendations
            correlation.recommendations = self._generate_recommendations(
                gc_event, correlation.running_stages, correlation.data_metrics
            )

            correlations.append(correlation)

        return correlations

    def _determine_likely_cause(
        self,
        gc_event: GCEvent,
        running_stages: list[SparkStage],
        data_metrics: dict[str, Any],
    ) -> Optional[str]:
        """Determine the likely cause of a GC event.

        Args:
            gc_event: The GC event
            running_stages: Stages running at GC time
            data_metrics: Data volume metrics

        Returns:
            Likely cause description
        """
        causes = []

        # Check GC type
        if gc_event.gc_type.value == "full_gc":
            causes.append("Full GC triggered by old generation exhaustion")

        # Check data volume
        input_gb = data_metrics.get("total_input_bytes", 0) / (1024**3)
        if input_gb > 5:
            causes.append(f"Large data volume ({input_gb:.1f} GB input)")

        # Check spill
        spill_gb = data_metrics.get("total_spill_bytes", 0) / (1024**3)
        if spill_gb > 1:
            causes.append(f"Memory spilling detected ({spill_gb:.1f} GB)")

        # Check trigger
        if gc_event.trigger:
            if "Allocation Failure" in gc_event.trigger:
                causes.append("Heap allocation failure - insufficient memory")
            elif "Concurrent Mode Failure" in gc_event.trigger:
                causes.append("Concurrent GC failed to keep up with allocation")
            elif "System.gc()" in gc_event.trigger:
                causes.append("Explicit System.gc() call")

        # Check memory freed
        if gc_event.memory_before_bytes and gc_event.memory_after_bytes:
            freed_gb = (gc_event.memory_before_bytes - gc_event.memory_after_bytes) / (1024**3)
            if freed_gb > 5:
                causes.append(f"Large memory reclamation ({freed_gb:.1f} GB freed)")

        # Check stage characteristics
        for stage in running_stages:
            if stage.num_tasks > 100:
                causes.append(f"Large stage with {stage.num_tasks} tasks")
            if stage.spill_bytes > 1024**3:  # > 1GB spill
                causes.append("Stage experiencing significant spilling")

        return "; ".join(causes) if causes else None

    def _generate_recommendations(
        self,
        gc_event: GCEvent,
        running_stages: list[SparkStage],
        data_metrics: dict[str, Any],
    ) -> list[str]:
        """Generate recommendations based on GC event analysis.

        Args:
            gc_event: The GC event
            running_stages: Stages running at GC time
            data_metrics: Data volume metrics

        Returns:
            List of recommendation strings
        """
        recommendations = []

        # Based on GC type
        if gc_event.gc_type.value == "full_gc":
            recommendations.append(
                "Increase driver memory (-Xmx) or add --conf spark.driver.memory=8g"
            )
            recommendations.append(
                "Consider using G1GC with -XX:MaxGCPauseMillis=200 for more predictable pauses"
            )

        # Based on data volume
        input_gb = data_metrics.get("total_input_bytes", 0) / (1024**3)
        if input_gb > 2:
            recommendations.append(
                f"Process {input_gb:.0f}GB in smaller batches using .repartition() or coalesce()"
            )

        # Based on spill
        spill_gb = data_metrics.get("total_spill_bytes", 0) / (1024**3)
        if spill_gb > 0.5:
            recommendations.append(
                "Increase executor memory or add more partitions to reduce per-task memory"
            )
            recommendations.append(
                "Check for data skew - some partitions may be much larger than others"
            )

        # Based on memory freed
        if gc_event.memory_before_bytes and gc_event.memory_after_bytes:
            heap_max = gc_event.heap_max_bytes or gc_event.memory_before_bytes
            utilization = (gc_event.memory_before_bytes / heap_max * 100) if heap_max > 0 else 0
            if utilization > 80:
                recommendations.append(
                    f"Heap utilization at {utilization:.0f}% - increase heap size or reduce data per operation"
                )

        # Based on trigger
        if gc_event.trigger and "System.gc()" in gc_event.trigger:
            recommendations.append(
                "Remove explicit System.gc() calls - let JVM manage GC automatically"
            )

        # General recommendations for critical events
        if gc_event.severity.value == "critical":
            recommendations.append(
                "CRITICAL: Consider adding checkpoint() to break long lineage chains"
            )
            recommendations.append(
                "Review driver logs for OOM warnings before this event"
            )

        return recommendations

    def analyze_notebook_code(
        self,
        notebook_path: str,
        notebook_content: Optional[str] = None,
        command_id: Optional[str] = None,
    ) -> list[CodeIssue]:
        """Analyze notebook code for problematic patterns.

        Args:
            notebook_path: Path to notebook
            notebook_content: Notebook content (or None to load from cache)
            command_id: Specific command to analyze

        Returns:
            List of code issues found
        """
        issues = []

        if not notebook_content:
            logger.warning(f"No content available for notebook: {notebook_path}")
            return issues

        # Parse notebook content
        lines = notebook_content.split("\n")

        # Track command boundaries if command_id specified
        in_target_command = command_id is None
        current_command_start = 0

        for line_num, line in enumerate(lines, 1):
            # Check for command boundaries (Databricks notebook format)
            if "# COMMAND ----------" in line:
                in_target_command = True
                current_command_start = line_num

            if not in_target_command:
                continue

            # Check each pattern category
            for category, patterns in self.code_patterns_compiled.items():
                for pattern in patterns:
                    match = pattern.search(line)
                    if match:
                        issue = CodeIssue(
                            notebook_path=notebook_path,
                            command_id=command_id,
                            pattern_type=category,
                            pattern_match=match.group(0),
                            line_number=line_num,
                            code_snippet=line.strip()[:100],
                            severity="high" if category == "collect_operations" else "medium",
                            recommendation=self._get_recommendation_for_pattern(
                                category, match.group(0)
                            ),
                        )
                        issues.append(issue)

        return issues

    def _get_recommendation_for_pattern(self, category: str, pattern: str) -> Optional[str]:
        """Get recommendation for a specific pattern match.

        Args:
            category: Pattern category
            pattern: Matched pattern

        Returns:
            Recommendation string
        """
        if category in self.recommendations_map:
            # Find the specific pattern
            for key, rec in self.recommendations_map[category].items():
                if key in pattern:
                    return rec

        return "Review this operation for memory efficiency"

    def correlate_with_driver_logs(
        self,
        gc_events: list[GCEvent],
        driver_log_entries: list[dict[str, Any]],
        time_window_ms: int = 5000,
    ) -> list[GCEventCorrelation]:
        """Correlate GC events with driver log entries.

        Args:
            gc_events: List of GC events
            driver_log_entries: Parsed driver log entries
            time_window_ms: Time window to look for related entries

        Returns:
            List of correlations with driver log context
        """
        # This would require additional driver log parsing
        # For now, return empty correlations
        return []

    def get_notebook_summary(
        self, correlations: list[GCEventCorrelation]
    ) -> dict[str, Any]:
        """Generate summary of notebook involvement in GC events.

        Args:
            correlations: List of correlations

        Returns:
            Summary dict
        """
        notebook_stats: dict[str, dict[str, Any]] = {}

        for corr in correlations:
            for notebook in corr.running_notebooks:
                path = notebook.get("path", "unknown")
                if path not in notebook_stats:
                    notebook_stats[path] = {
                        "notebook_path": path,
                        "gc_events_involved": 0,
                        "critical_events": 0,
                        "total_data_processed": 0,
                        "code_issues": [],
                        "job_ids": set(),
                    }

                stats = notebook_stats[path]
                stats["gc_events_involved"] += 1

                if corr.gc_event.severity.value == "critical":
                    stats["critical_events"] += 1

                stats["total_data_processed"] += corr.data_metrics.get(
                    "total_input_bytes", 0
                )

                if corr.job_ids:
                    stats["job_ids"].update(j.job_id for j in corr.running_jobs)

        # Convert sets to lists for JSON serialization
        for stats in notebook_stats.values():
            stats["job_ids"] = list(stats["job_ids"])
            stats["total_data_processed_formatted"] = (
                f"{stats['total_data_processed'] / (1024**3):.1f} GB"
                if stats["total_data_processed"] > 0
                else "0 B"
            )

        # Sort by critical events, then by total involvement
        sorted_stats = sorted(
            notebook_stats.values(),
            key=lambda x: (-x["critical_events"], -x["gc_events_involved"]),
        )

        return {
            "total_notebooks_affected": len(notebook_stats),
            "notebook_statistics": sorted_stats,
            "most_problematic": sorted_stats[0] if sorted_stats else None,
        }

    def get_code_pattern_summary(
        self, correlations: list[GCEventCorrelation]
    ) -> dict[str, Any]:
        """Generate summary of problematic code patterns found.

        Args:
            correlations: List of correlations

        Returns:
            Summary dict
        """
        pattern_counts: dict[str, int] = {}
        pattern_examples: dict[str, list[str]] = {}

        for corr in correlations:
            for issue in corr.code_issues:
                key = f"{issue.pattern_type}:{issue.pattern_match}"
                pattern_counts[key] = pattern_counts.get(key, 0) + 1

                if key not in pattern_examples:
                    pattern_examples[key] = []

                if len(pattern_examples[key]) < 5:  # Keep up to 5 examples
                    example = f"{issue.notebook_path}:{issue.line_number}"
                    if example not in pattern_examples[key]:
                        pattern_examples[key].append(example)

        return {
            "total_issues": sum(pattern_counts.values()),
            "pattern_breakdown": pattern_counts,
            "examples": pattern_examples,
        }
