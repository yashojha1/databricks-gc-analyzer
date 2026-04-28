#!/usr/bin/env python3
"""Databricks GC Analyzer - Main CLI entry point.

Analyzes Databricks cluster logs to identify garbage collection issues,
correlate them with notebook execution, and generate actionable reports.

Usage:
    python main.py analyze --cluster-id <id> --start-time <time> --end-time <time>
    python main.py analyze-local --log-dir <path>
"""

import logging
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional

import pytz
from rich.console import Console
from rich.logging import RichHandler
from rich.table import Table

from config import Config
from src.event_log_parser import EventLogParser
from src.gc_detector import GCDetector, Severity
from src.log_collector import LogCollector
from src.notebook_correlator import NotebookCorrelator
from src.report_generator import ReportGenerator
from src.utils import convert_to_est, format_duration, format_bytes, parse_timestamp

# Setup logging
console = Console()
logging.basicConfig(
    level=logging.INFO,
    format="%(message)s",
    handlers=[RichHandler(console=console, rich_tracebacks=True)],
)
logger = logging.getLogger(__name__)


def analyze_cluster(
    cluster_id: str,
    start_time: Optional[str] = None,
    end_time: Optional[str] = None,
    output_dir: str = "./gc-report",
    timezone: str = "EST",
    host: Optional[str] = None,
    token: Optional[str] = None,
) -> None:
    """Analyze a Databricks cluster for GC issues.

    Args:
        cluster_id: Databricks cluster ID
        start_time: Start time for analysis (ISO format or natural language)
        end_time: End time for analysis
        output_dir: Directory for output reports
        timezone: Timezone for report timestamps
        host: Databricks host (optional, uses env if not provided)
        token: Databricks token (optional, uses env if not provided)
    """
    console.print("\n[bold blue]Databricks GC Analyzer[/bold blue]\n")

    # Create configuration
    config = Config.from_env()
    config.cluster_id = cluster_id
    config.output_dir = output_dir
    config.timezone = timezone

    if host:
        config.databricks_host = host
    if token:
        config.databricks_token = token

    # Validate configuration
    errors = config.validate()
    if errors:
        console.print("[red]Configuration errors:[/red]")
        for error in errors:
            console.print(f"  - {error}")
        console.print("\n[yellow]Set environment variables or use --host and --token options[/yellow]")
        console.print("  DATABRICKS_HOST=https://your-instance.cloud.databricks.com")
        console.print("  DATABRICKS_TOKEN=dapi...")
        sys.exit(1)

    # Parse time range
    if start_time:
        config.start_time = start_time
    if end_time:
        config.end_time = end_time

    # Default to last 7 days if not specified
    if not config.start_time:
        config.start_time = (datetime.now(pytz.UTC) - timedelta(days=7)).isoformat()
    if not config.end_time:
        config.end_time = datetime.now(pytz.UTC).isoformat()

    console.print(f"[dim]Cluster: {cluster_id}[/dim]")
    console.print(f"[dim]Time range: {config.start_time} to {config.end_time}[/dim]")
    console.print(f"[dim]Output: {output_dir}[/dim]\n")

    # Initialize components
    log_collector = LogCollector(config)
    gc_detector = GCDetector(config)
    notebook_correlator = NotebookCorrelator(config)
    report_generator = ReportGenerator(config, Path(output_dir))

    try:
        # Collect logs
        console.print("[bold]Step 1/5: Collecting cluster logs...[/bold]")
        output_path = Path(output_dir)

        cluster_info = log_collector.get_cluster_info()
        console.print(f"  Cluster: [cyan]{cluster_info.get('cluster_name', 'Unknown')}[/cyan]")
        console.print(f"  Driver Memory: [cyan]{cluster_info.get('driver_memory_gb', 'Unknown')} GB[/cyan]")

        # Download and parse driver logs
        console.print("\n[bold]Step 2/5: Downloading driver logs...[/bold]")
        driver_logs = log_collector.download_driver_logs(
            output_path / "driver_logs",
            parse_timestamp(config.start_time) if config.start_time else None,
            parse_timestamp(config.end_time) if config.end_time else None,
        )
        console.print(f"  Downloaded [cyan]{len(driver_logs)}[/cyan] log files")

        # Download and parse event logs
        console.print("\n[bold]Step 3/5: Downloading Spark event logs...[/bold]")
        event_logs = log_collector.download_event_logs(output_path / "event_logs")
        console.print(f"  Downloaded [cyan]{len(event_logs)}[/cyan] event log files")

        # Parse GC events
        console.print("\n[bold]Step 4/5: Analyzing GC events...[/bold]")
        gc_events = []

        if driver_logs:
            gc_events = log_collector.parse_driver_logs(driver_logs)
            console.print(f"  Found [cyan]{len(gc_events)}[/cyan] GC events")

            critical_count = len([e for e in gc_events if e.severity == Severity.CRITICAL])
            warning_count = len([e for e in gc_events if e.severity == Severity.WARNING])
            console.print(f"  Critical: [red]{critical_count}[/red], Warning: [yellow]{warning_count}[/yellow]")

        # Parse Spark events
        spark_events = []
        spark_jobs = {}
        spark_stages = {}

        if event_logs:
            parser = EventLogParser(config)
            for log_file in event_logs:
                events = parser.parse(log_file)
                spark_events.extend(events)
                spark_jobs = parser.jobs
                spark_stages = parser.stages

            console.print(f"  Parsed [cyan]{len(spark_jobs)}[/cyan] jobs, [cyan]{len(spark_stages)}[/cyan] stages")

        # Correlate events
        console.print("\n[bold]Step 5/5: Correlating events and generating reports...[/bold]")

        correlations = []
        notebook_summary = {"total_notebooks_affected": 0, "notebook_statistics": []}

        if gc_events:
            correlations = notebook_correlator.correlate_with_spark_events(
                gc_events, spark_jobs, spark_stages
            )
            notebook_summary = notebook_correlator.get_notebook_summary(correlations)

            if notebook_summary.get("most_problematic"):
                most_problematic = notebook_summary["most_problematic"]
                console.print(f"  Most problematic notebook: [yellow]{most_problematic['notebook_path']}[/yellow]")

        # Generate reports
        spark_summary = parser.get_summary() if event_logs else None
        report_paths = report_generator.generate_all_reports(
            cluster_info,
            gc_events,
            correlations,
            notebook_summary,
            spark_summary,
        )

        # Print summary
        console.print("\n[bold green]Analysis Complete![/bold green]\n")

        # Summary table
        summary = gc_detector.get_summary_statistics(gc_events) if gc_events else {"total_events": 0}

        table = Table(title="Summary")
        table.add_column("Metric", style="cyan")
        table.add_column("Value", style="white")

        table.add_row("Total GC Events", str(summary.get("total_events", 0)))
        table.add_row("Critical Events", f"[red]{summary.get('critical_events', 0)}[/red]")
        table.add_row("Warning Events", f"[yellow]{summary.get('warning_events', 0)}[/yellow]")
        table.add_row("Total Pause Time", summary.get("total_pause_time_formatted", "0s"))
        table.add_row("Max Pause Time", summary.get("max_pause_formatted", "0s"))
        table.add_row("Notebooks Affected", str(notebook_summary.get("total_notebooks_affected", 0)))

        console.print(table)

        # Report paths
        console.print("\n[bold]Reports generated:[/bold]")
        for report_type, path in report_paths.items():
            console.print(f"  {report_type.upper()}: [cyan]{path}[/cyan]")

        # Print critical events
        critical_events = [e for e in gc_events if e.severity == Severity.CRITICAL]
        if critical_events:
            console.print("\n[bold red]Critical Events (action required):[/bold red]")
            for event in critical_events[:5]:
                console.print(f"\n  [{event.timestamp_est.strftime('%Y-%m-%d %H:%M:%S %Z')}]")
                console.print(f"    Duration: [red]{format_duration(event.duration_ms)}[/red]")
                console.print(f"    Trigger: {event.trigger or 'Unknown'}")
                if event.notebook_path:
                    console.print(f"    Notebook: [yellow]{event.notebook_path}[/yellow]")

    except Exception as e:
        logger.exception("Analysis failed")
        console.print(f"\n[red]Error: {e}[/red]")
        sys.exit(1)


def analyze_local(
    log_dir: str,
    output_dir: str = "./gc-report",
    timezone: str = "EST",
) -> None:
    """Analyze local log files.

    Args:
        log_dir: Directory containing log files
        output_dir: Directory for output reports
        timezone: Timezone for report timestamps
    """
    console.print("\n[bold blue]Databricks GC Analyzer - Local Mode[/bold blue]\n")

    config = Config(
        databricks_host="local",
        databricks_token="local",
        cluster_id="local",
        output_dir=output_dir,
        timezone=timezone,
    )

    log_path = Path(log_dir)
    if not log_path.exists():
        console.print(f"[red]Log directory not found: {log_dir}[/red]")
        sys.exit(1)

    # Initialize components
    gc_detector = GCDetector(config)
    notebook_correlator = NotebookCorrelator(config)
    report_generator = ReportGenerator(config, Path(output_dir))

    # Find and parse log files
    console.print(f"[bold]Scanning logs in: {log_dir}[/bold]")

    log_files = list(log_path.glob("*.log")) + list(log_path.glob("*.log.gz"))
    console.print(f"Found [cyan]{len(log_files)}[/cyan] log files")

    gc_events = []
    for log_file in log_files:
        console.print(f"  Parsing: {log_file.name}")
        try:
            with open(log_file, "r", encoding="utf-8", errors="replace") as f:
                content = f.read()
            events = gc_detector.parse_log_content(content, log_file.name)
            gc_events.extend(events)
        except Exception as e:
            console.print(f"    [red]Error: {e}[/red]")

    console.print(f"\nTotal GC events found: [cyan]{len(gc_events)}[/cyan]")

    # Generate reports
    correlations = notebook_correlator.correlate_with_spark_events(gc_events, {}, {})
    notebook_summary = notebook_correlator.get_notebook_summary(correlations)

    report_paths = report_generator.generate_all_reports(
        {"cluster_name": "Local Analysis", "cluster_id": "local"},
        gc_events,
        correlations,
        notebook_summary,
        None,
    )

    console.print("\n[bold green]Analysis Complete![/bold green]")
    console.print(f"\nReports: {list(report_paths.keys())}")


def main():
    """Main entry point."""
    import argparse

    parser = argparse.ArgumentParser(
        description="Databricks GC Analyzer - Analyze garbage collection issues",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Analyze a cluster (uses env vars for auth)
  python main.py analyze --cluster-id 1234-567890-abc123

  # Analyze with explicit credentials
  python main.py analyze --cluster-id 1234-567890 --host https://... --token dapi...

  # Analyze local log files
  python main.py analyze-local --log-dir /path/to/logs

  # Custom time range
  python main.py analyze --cluster-id 1234 --start-time "2026-04-20T00:00:00Z" --end-time "2026-04-27T23:59:59Z"

Environment Variables:
  DATABRICKS_HOST       Databricks workspace URL
  DATABRICKS_TOKEN      Databricks personal access token
  DATABRICKS_CLUSTER_ID Default cluster ID to analyze
        """,
    )

    subparsers = parser.add_subparsers(dest="command", help="Command to run")

    # Analyze cluster command
    analyze_parser = subparsers.add_parser("analyze", help="Analyze a Databricks cluster")
    analyze_parser.add_argument(
        "--cluster-id", required=True, help="Databricks cluster ID"
    )
    analyze_parser.add_argument(
        "--start-time", help="Start time (ISO format, e.g., 2026-04-20T00:00:00Z)"
    )
    analyze_parser.add_argument(
        "--end-time", help="End time (ISO format)"
    )
    analyze_parser.add_argument(
        "--output-dir", default="./gc-report", help="Output directory"
    )
    analyze_parser.add_argument(
        "--timezone", default="EST", help="Timezone for reports"
    )
    analyze_parser.add_argument(
        "--host", help="Databricks host (overrides env var)"
    )
    analyze_parser.add_argument(
        "--token", help="Databricks token (overrides env var)"
    )

    # Analyze local command
    local_parser = subparsers.add_parser("analyze-local", help="Analyze local log files")
    local_parser.add_argument(
        "--log-dir", required=True, help="Directory containing log files"
    )
    local_parser.add_argument(
        "--output-dir", default="./gc-report", help="Output directory"
    )
    local_parser.add_argument(
        "--timezone", default="EST", help="Timezone for reports"
    )

    args = parser.parse_args()

    if args.command == "analyze":
        analyze_cluster(
            cluster_id=args.cluster_id,
            start_time=args.start_time,
            end_time=args.end_time,
            output_dir=args.output_dir,
            timezone=args.timezone,
            host=args.host,
            token=args.token,
        )
    elif args.command == "analyze-local":
        analyze_local(
            log_dir=args.log_dir,
            output_dir=args.output_dir,
            timezone=args.timezone,
        )
    else:
        parser.print_help()
        sys.exit(1)


if __name__ == "__main__":
    main()
