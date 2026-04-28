"""Report generation module for Databricks GC Analyzer.

Generates comprehensive HTML and Markdown reports with GC analysis,
timeline views, and actionable recommendations.
"""

import logging
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

import pytz
from jinja2 import Template

from ..config import Config
from .gc_detector import GCEvent, Severity
from .notebook_correlator import GCEventCorrelation, NotebookCorrelator

logger = logging.getLogger(__name__)


class ReportGenerator:
    """Generates analysis reports."""

    def __init__(self, config: Config, output_dir: Path):
        """Initialize report generator.

        Args:
            config: Configuration object
            output_dir: Directory to write reports
        """
        self.config = config
        self.output_dir = output_dir
        self.output_dir.mkdir(parents=True, exist_ok=True)

    def generate_all_reports(
        self,
        cluster_info: dict[str, Any],
        gc_events: list[GCEvent],
        correlations: list[GCEventCorrelation],
        notebook_summary: dict[str, Any],
        spark_summary: Optional[dict[str, Any]] = None,
    ) -> dict[str, Path]:
        """Generate all report formats.

        Args:
            cluster_info: Cluster information
            gc_events: List of GC events
            correlations: Correlated GC events with notebook data
            notebook_summary: Summary of notebook involvement
            spark_summary: Optional Spark event log summary

        Returns:
            Dict mapping report type to file path
        """
        report_paths = {}

        # Generate Markdown report
        md_path = self.generate_markdown_report(
            cluster_info, gc_events, correlations, notebook_summary, spark_summary
        )
        report_paths["markdown"] = md_path

        # Generate HTML report
        html_path = self.generate_html_report(
            cluster_info, gc_events, correlations, notebook_summary, spark_summary
        )
        report_paths["html"] = html_path

        # Generate JSON data export
        json_path = self.generate_json_export(
            cluster_info, gc_events, correlations, notebook_summary, spark_summary
        )
        report_paths["json"] = json_path

        logger.info(f"Generated reports: {list(report_paths.keys())}")
        return report_paths

    def generate_markdown_report(
        self,
        cluster_info: dict[str, Any],
        gc_events: list[GCEvent],
        correlations: list[GCEventCorrelation],
        notebook_summary: dict[str, Any],
        spark_summary: Optional[dict[str, Any]] = None,
    ) -> Path:
        """Generate Markdown report.

        Returns:
            Path to generated report
        """
        report_time = datetime.now(pytz.timezone(self.config.timezone))

        # Calculate statistics
        critical_events = [e for e in gc_events if e.severity == Severity.CRITICAL]
        warning_events = [e for e in gc_events if e.severity == Severity.WARNING]
        total_pause_ms = sum(e.duration_ms for e in gc_events)

        # Build report content
        content = f"""# Databricks GC Analysis Report

**Generated:** {report_time.strftime('%Y-%m-%d %H:%M:%S %Z')}
**Cluster:** {cluster_info.get('cluster_name', 'Unknown')} ({cluster_info.get('cluster_id', 'Unknown')})
**Analysis Period:** {self.config.start_time or 'N/A'} to {self.config.end_time or 'N/A'}

---

## Executive Summary

| Metric | Value |
|--------|-------|
| Total GC Events | {len(gc_events)} |
| Critical Events (>5s) | {len(critical_events)} |
| Warning Events (>2s) | {len(warning_events)} |
| Total Pause Time | {self._format_duration(total_pause_ms)} |
| Max Pause Time | {self._format_duration(max((e.duration_ms for e in gc_events), default=0))} |
| Notebooks Affected | {notebook_summary.get('total_notebooks_affected', 0)} |

---

## Cluster Configuration

| Property | Value |
|----------|-------|
| Cluster Name | {cluster_info.get('cluster_name', 'Unknown')} |
| Node Type | {cluster_info.get('node_type_id', 'Unknown')} |
| Driver Node Type | {cluster_info.get('driver_node_type_id', 'Unknown')} |
| Driver Memory | {cluster_info.get('driver_memory_gb', 'Unknown')} GB |
| Num Workers | {cluster_info.get('num_workers', 'Unknown')} |
| Spark Version | {cluster_info.get('spark_version', 'Unknown')} |

---

## Critical GC Events Timeline

"""

        # Add critical events
        if critical_events:
            for event in sorted(critical_events, key=lambda e: e.timestamp):
                content += self._format_event_markdown(event)
        else:
            content += "*No critical GC events detected.*\n"

        content += "\n---\n\n## All GC Events\n\n"

        # Add all events table
        content += "| Timestamp (EST) | Type | Duration | Severity | Memory Before | Memory After | Trigger |\n"
        content += "|-----------------|------|----------|----------|---------------|--------------|---------|\n"

        for event in sorted(gc_events, key=lambda e: e.timestamp):
            ts_est = event.timestamp_est.strftime("%Y-%m-%d %H:%M:%S")
            content += f"| {ts_est} | {event.gc_type.value} | {self._format_duration(event.duration_ms)} | {event.severity.value} | {event.memory_before_bytes and self._format_bytes(event.memory_before_bytes) or 'N/A'} | {event.memory_after_bytes and self._format_bytes(event.memory_after_bytes) or 'N/A'} | {event.trigger or 'N/A'} |\n"

        content += "\n---\n\n## Problematic Notebooks\n\n"

        # Add notebook summary
        notebook_stats = notebook_summary.get("notebook_statistics", [])
        if notebook_stats:
            content += "| Notebook | GC Events | Critical Events | Data Processed |\n"
            content += "|----------|-----------|-----------------|----------------|\n"
            for stats in notebook_stats[:10]:  # Top 10
                content += f"| {stats['notebook_path']} | {stats['gc_events_involved']} | {stats['critical_events']} | {stats.get('total_data_processed_formatted', 'N/A')} |\n"
        else:
            content += "*No notebook correlation data available.*\n"

        content += "\n---\n\n## Correlated Events with Data Context\n\n"

        # Add detailed correlations
        for i, corr in enumerate(correlations[:20], 1):  # Top 20 correlations
            if corr.gc_event.severity in [Severity.CRITICAL, Severity.WARNING]:
                content += f"### Event {i}: {corr.gc_event.timestamp_est.strftime('%Y-%m-%d %H:%M:%S %Z')}\n\n"
                content += f"- **Type:** {corr.gc_event.gc_type.value}\n"
                content += f"- **Duration:** {self._format_duration(corr.gc_event.duration_ms)}\n"
                content += f"- **Likely Cause:** {corr.likely_cause or 'Unknown'}\n"

                if corr.running_notebooks:
                    content += "- **Running Notebooks:**\n"
                    for nb in corr.running_notebooks:
                        content += f"  - `{nb.get('path', 'Unknown')}`"
                        if nb.get('command_id'):
                            content += f" (Command: {nb['command_id']})"
                        content += "\n"

                if corr.data_metrics:
                    content += "- **Data Being Processed:**\n"
                    if corr.data_metrics.get('total_input_bytes', 0) > 0:
                        content += f"  - Input: {self._format_bytes(corr.data_metrics['total_input_bytes'])}\n"
                    if corr.data_metrics.get('total_shuffle_read_bytes', 0) > 0:
                        content += f"  - Shuffle Read: {self._format_bytes(corr.data_metrics['total_shuffle_read_bytes'])}\n"
                    if corr.data_metrics.get('total_spill_bytes', 0) > 0:
                        content += f"  - Spill: {self._format_bytes(corr.data_metrics['total_spill_bytes'])}\n"

                if corr.recommendations:
                    content += "- **Recommendations:**\n"
                    for rec in corr.recommendations:
                        content += f"  - {rec}\n"

                content += "\n"

        content += "\n---\n\n## Recommendations Summary\n\n"

        # Aggregate recommendations
        all_recommendations = []
        for corr in correlations:
            all_recommendations.extend(corr.recommendations)

        # Count and deduplicate
        rec_counts = {}
        for rec in all_recommendations:
            rec_counts[rec] = rec_counts.get(rec, 0) + 1

        sorted_recs = sorted(rec_counts.items(), key=lambda x: -x[1])
        for rec, count in sorted_recs[:15]:  # Top 15 recommendations
            content += f"- [{count}x] {rec}\n"

        content += "\n---\n\n## Future Prevention Strategies\n\n"
        content += """### Configuration Changes

1. **Increase Driver Memory**
   ```
   --conf spark.driver.memory=8g
   --conf spark.driver.memoryOverhead=2g
   ```

2. **Tune GC Settings**
   ```
   --conf spark.executor.extraJavaOptions="-XX:+UseG1GC -XX:MaxGCPauseMillis=200 -XX:InitiatingHeapOccupancyPercent=35"
   ```

3. **Enable Off-Heap Memory**
   ```
   --conf spark.memory.offHeap.enabled=true
   --conf spark.memory.offHeap.size=2g
   ```

### Code Best Practices

1. **Avoid Driver-Heavy Operations**
   - Replace `.collect()` with `.toLocalIterator()` or `.take(n)`
   - Avoid `.toPandas()` on large DataFrames
   - Use `.show()` or `.limit(n).toPandas()` for exploration

2. **Manage Data Partitions**
   - Add `.repartition()` before large transformations
   - Use `.checkpoint()` to break long lineage chains
   - Consider bucketing for repeated joins

3. **Handle Data Skew**
   - Use `broadcast()` for small table joins
   - Salt keys for skewed aggregations
   - Monitor task duration variance

4. **Optimize Memory Usage**
   - Cache only when reused 2+ times
   - Use `.unpersist()` when done
   - Avoid Python UDFs when Spark SQL functions suffice

### Monitoring

1. Set up alerts for GC pause times > 2 seconds
2. Monitor driver heap utilization trends
3. Track shuffle spill metrics per job
4. Review Spark UI for straggler tasks

---

*Report generated by Databricks GC Analyzer*
"""

        # Write report
        report_path = self.output_dir / "gc_analysis_report.md"
        with open(report_path, "w", encoding="utf-8") as f:
            f.write(content)

        return report_path

    def _format_event_markdown(self, event: GCEvent) -> str:
        """Format a single GC event for Markdown."""
        content = f"### [{event.timestamp_est.strftime('%Y-%m-%d %H:%M:%S %Z')}] {event.gc_type.value.upper()}\n\n"
        content += f"- **Duration:** {self._format_duration(event.duration_ms)}\n"
        content += f"- **Trigger:** {event.trigger or 'Unknown'}\n"

        if event.memory_before_bytes and event.memory_after_bytes:
            freed = event.memory_before_bytes - event.memory_after_bytes
            content += f"- **Memory:** {self._format_bytes(event.memory_before_bytes)} → {self._format_bytes(event.memory_after_bytes)} (freed {self._format_bytes(freed)})\n"

        if event.notebook_path:
            content += f"- **Notebook:** `{event.notebook_path}`\n"

        if event.command_id:
            content += f"- **Command ID:** {event.command_id}\n"

        content += f"\n**Raw Log:**\n```\n{event.raw_message[:300]}\n```\n\n"

        return content

    def generate_html_report(
        self,
        cluster_info: dict[str, Any],
        gc_events: list[GCEvent],
        correlations: list[GCEventCorrelation],
        notebook_summary: dict[str, Any],
        spark_summary: Optional[dict[str, Any]] = None,
    ) -> Path:
        """Generate HTML report with interactive elements.

        Returns:
            Path to generated report
        """
        template = Template(self._get_html_template())

        # Prepare data for template
        critical_events = [e for e in gc_events if e.severity == Severity.CRITICAL]
        warning_events = [e for e in gc_events if e.severity == Severity.WARNING]

        report_data = {
            "report_time": datetime.now(pytz.timezone(self.config.timezone)).strftime("%Y-%m-%d %H:%M:%S %Z"),
            "cluster_info": cluster_info,
            "total_events": len(gc_events),
            "critical_events": len(critical_events),
            "warning_events": len(warning_events),
            "total_pause_ms": sum(e.duration_ms for e in gc_events),
            "events": [e.to_dict() for e in sorted(gc_events, key=lambda x: x.timestamp)],
            "correlations": [c.to_dict() for c in correlations[:50]],  # Limit for HTML size
            "notebook_summary": notebook_summary,
            "spark_summary": spark_summary,
        }

        html_content = template.render(report_data)

        report_path = self.output_dir / "gc_analysis_report.html"
        with open(report_path, "w", encoding="utf-8") as f:
            f.write(html_content)

        return report_path

    def _get_html_template(self) -> str:
        """Return HTML template for report."""
        return """<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Databricks GC Analysis Report</title>
    <style>
        :root {
            --critical: #dc3545;
            --warning: #ffc107;
            --info: #17a2b8;
            --success: #28a745;
        }
        body {
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
            line-height: 1.6;
            max-width: 1400px;
            margin: 0 auto;
            padding: 20px;
            background: #f5f5f5;
        }
        .container {
            background: white;
            border-radius: 8px;
            padding: 30px;
            box-shadow: 0 2px 4px rgba(0,0,0,0.1);
        }
        h1 { color: #333; border-bottom: 3px solid #007bff; padding-bottom: 10px; }
        h2 { color: #495057; margin-top: 30px; }
        .summary-grid {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
            gap: 20px;
            margin: 20px 0;
        }
        .summary-card {
            background: #f8f9fa;
            padding: 20px;
            border-radius: 8px;
            text-align: center;
        }
        .summary-card.critical { border-left: 4px solid var(--critical); }
        .summary-card.warning { border-left: 4px solid var(--warning); }
        .summary-card.info { border-left: 4px solid var(--info); }
        .summary-card .value {
            font-size: 2em;
            font-weight: bold;
            color: #333;
        }
        .summary-card .label {
            color: #666;
            font-size: 0.9em;
        }
        table {
            width: 100%;
            border-collapse: collapse;
            margin: 20px 0;
        }
        th, td {
            padding: 12px;
            text-align: left;
            border-bottom: 1px solid #dee2e6;
        }
        th {
            background: #f8f9fa;
            font-weight: 600;
        }
        tr:hover { background: #f8f9fa; }
        .severity-critical { color: var(--critical); font-weight: bold; }
        .severity-warning { color: var(--warning); font-weight: bold; }
        .severity-info { color: var(--info); }
        .timeline {
            position: relative;
            padding-left: 30px;
        }
        .timeline-item {
            position: relative;
            padding: 15px;
            margin: 10px 0;
            background: #f8f9fa;
            border-radius: 8px;
            border-left: 4px solid var(--info);
        }
        .timeline-item.critical { border-left-color: var(--critical); }
        .timeline-item.warning { border-left-color: var(--warning); }
        .timeline-item::before {
            content: '';
            position: absolute;
            left: -24px;
            top: 20px;
            width: 12px;
            height: 12px;
            border-radius: 50%;
            background: var(--info);
        }
        .timeline-item.critical::before { background: var(--critical); }
        .timeline-item.warning::before { background: var(--warning); }
        .recommendation {
            background: #e7f3ff;
            padding: 10px 15px;
            border-radius: 4px;
            margin: 5px 0;
        }
        .code-snippet {
            background: #2d2d2d;
            color: #f8f8f2;
            padding: 10px;
            border-radius: 4px;
            font-family: 'Monaco', 'Consolas', monospace;
            font-size: 0.9em;
            overflow-x: auto;
        }
        .notebook-path {
            font-family: monospace;
            background: #e9ecef;
            padding: 2px 6px;
            border-radius: 3px;
        }
        .chart-container {
            height: 300px;
            margin: 20px 0;
        }
        details {
            margin: 10px 0;
        }
        summary {
            cursor: pointer;
            font-weight: 600;
        }
    </style>
</head>
<body>
    <div class="container">
        <h1>Databricks GC Analysis Report</h1>
        <p><strong>Generated:</strong> {{ report_time }}</p>
        <p><strong>Cluster:</strong> {{ cluster_info.cluster_name }} ({{ cluster_info.cluster_id }})</p>

        <h2>Executive Summary</h2>
        <div class="summary-grid">
            <div class="summary-card info">
                <div class="value">{{ total_events }}</div>
                <div class="label">Total GC Events</div>
            </div>
            <div class="summary-card critical">
                <div class="value" style="color: var(--critical)">{{ critical_events }}</div>
                <div class="label">Critical Events (>5s)</div>
            </div>
            <div class="summary-card warning">
                <div class="value" style="color: var(--warning)">{{ warning_events }}</div>
                <div class="label">Warning Events (>2s)</div>
            </div>
            <div class="summary-card info">
                <div class="value">{{ (total_pause_ms / 1000) | round(1) }}s</div>
                <div class="label">Total Pause Time</div>
            </div>
        </div>

        <h2>Critical Events Timeline</h2>
        <div class="timeline">
            {% for event in events %}
                {% if event.severity == 'critical' or event.severity == 'warning' %}
                <div class="timeline-item {{ event.severity }}">
                    <strong>{{ event.timestamp_est }}</strong>
                    <br>
                    <span class="severity-{{ event.severity }}">{{ event.gc_type | upper }}</span>
                    - {{ event.duration_formatted }}
                    {% if event.trigger %} - {{ event.trigger }}{% endif %}
                    <br>
                    {% if event.notebook_path %}
                        <span class="notebook-path">{{ event.notebook_path }}</span>
                    {% endif %}
                    {% if event.memory_before and event.memory_after %}
                        <br><small>Memory: {{ event.memory_before }} → {{ event.memory_after }}</small>
                    {% endif %}
                </div>
                {% endif %}
            {% endfor %}
        </div>

        <h2>All GC Events</h2>
        <table>
            <thead>
                <tr>
                    <th>Timestamp (EST)</th>
                    <th>Type</th>
                    <th>Duration</th>
                    <th>Severity</th>
                    <th>Memory Before</th>
                    <th>Memory After</th>
                    <th>Notebook</th>
                </tr>
            </thead>
            <tbody>
                {% for event in events %}
                <tr>
                    <td>{{ event.timestamp_est }}</td>
                    <td>{{ event.gc_type }}</td>
                    <td>{{ event.duration_formatted }}</td>
                    <td class="severity-{{ event.severity }}">{{ event.severity }}</td>
                    <td>{{ event.memory_before or 'N/A' }}</td>
                    <td>{{ event.memory_after or 'N/A' }}</td>
                    <td><span class="notebook-path">{{ event.notebook_path or 'N/A' }}</span></td>
                </tr>
                {% endfor %}
            </tbody>
        </table>

        <h2>Correlated Events</h2>
        {% for corr in correlations %}
            {% if corr.gc_event.severity in ['critical', 'warning'] %}
            <details>
                <summary>
                    <strong>{{ corr.gc_event.timestamp_est }}</strong>
                    - {{ corr.gc_event.gc_type }} ({{ corr.gc_event.duration_formatted }})
                </summary>
                <div style="padding: 10px;">
                    <p><strong>Likely Cause:</strong> {{ corr.likely_cause or 'Unknown' }}</p>
                    {% if corr.running_notebooks %}
                    <p><strong>Running Notebooks:</strong></p>
                    <ul>
                        {% for nb in corr.running_notebooks %}
                        <li><span class="notebook-path">{{ nb.path }}</span></li>
                        {% endfor %}
                    </ul>
                    {% endif %}
                    {% if corr.data_metrics %}
                    <p><strong>Data Metrics:</strong></p>
                    <ul>
                        {% if corr.data_metrics.total_input_bytes %}
                        <li>Input: {{ corr.data_metrics.total_input_bytes }}</li>
                        {% endif %}
                        {% if corr.data_metrics.total_shuffle_read_bytes %}
                        <li>Shuffle Read: {{ corr.data_metrics.total_shuffle_read_bytes }}</li>
                        {% endif %}
                        {% if corr.data_metrics.total_spill_bytes %}
                        <li>Spill: {{ corr.data_metrics.total_spill_bytes }}</li>
                        {% endif %}
                    </ul>
                    {% endif %}
                    {% if corr.recommendations %}
                    <p><strong>Recommendations:</strong></p>
                    {% for rec in corr.recommendations %}
                    <div class="recommendation">{{ rec }}</div>
                    {% endfor %}
                    {% endif %}
                </div>
            </details>
            {% endif %}
        {% endfor %}

        <h2>Notebook Analysis</h2>
        {% if notebook_summary.notebook_statistics %}
        <table>
            <thead>
                <tr>
                    <th>Notebook</th>
                    <th>GC Events</th>
                    <th>Critical Events</th>
                    <th>Data Processed</th>
                </tr>
            </thead>
            <tbody>
                {% for stats in notebook_summary.notebook_statistics[:10] %}
                <tr>
                    <td><span class="notebook-path">{{ stats.notebook_path }}</span></td>
                    <td>{{ stats.gc_events_involved }}</td>
                    <td>{{ stats.critical_events }}</td>
                    <td>{{ stats.total_data_processed_formatted }}</td>
                </tr>
                {% endfor %}
            </tbody>
        </table>
        {% else %}
        <p>No notebook correlation data available.</p>
        {% endif %}
    </div>
</body>
</html>"""

    def generate_json_export(
        self,
        cluster_info: dict[str, Any],
        gc_events: list[GCEvent],
        correlations: list[GCEventCorrelation],
        notebook_summary: dict[str, Any],
        spark_summary: Optional[dict[str, Any]] = None,
    ) -> Path:
        """Generate JSON export for programmatic access.

        Returns:
            Path to generated JSON file
        """
        import json

        export_data = {
            "metadata": {
                "generated_at": datetime.now(pytz.timezone(self.config.timezone)).isoformat(),
                "cluster_id": cluster_info.get("cluster_id"),
                "cluster_name": cluster_info.get("cluster_name"),
                "analysis_period": {
                    "start": self.config.start_time,
                    "end": self.config.end_time,
                },
            },
            "cluster_info": cluster_info,
            "summary": {
                "total_gc_events": len(gc_events),
                "critical_events": len([e for e in gc_events if e.severity == Severity.CRITICAL]),
                "warning_events": len([e for e in gc_events if e.severity == Severity.WARNING]),
                "total_pause_ms": sum(e.duration_ms for e in gc_events),
            },
            "gc_events": [e.to_dict() for e in gc_events],
            "correlations": [c.to_dict() for c in correlations],
            "notebook_summary": notebook_summary,
            "spark_summary": spark_summary,
        }

        report_path = self.output_dir / "gc_analysis_data.json"
        with open(report_path, "w", encoding="utf-8") as f:
            json.dump(export_data, f, indent=2, default=str)

        return report_path

    def _format_duration(self, ms: float) -> str:
        """Format duration for reports."""
        if ms < 1000:
            return f"{ms:.0f}ms"
        elif ms < 60000:
            return f"{ms / 1000:.1f}s"
        else:
            minutes = int(ms / 60000)
            seconds = (ms % 60000) / 1000
            return f"{minutes}m {seconds:.0f}s"

    def _format_bytes(self, num_bytes: float) -> str:
        """Format bytes for reports."""
        for unit in ["B", "KB", "MB", "GB", "TB"]:
            if abs(num_bytes) < 1024.0:
                return f"{num_bytes:.1f} {unit}"
            num_bytes /= 1024.0
        return f"{num_bytes:.1f} PB"
