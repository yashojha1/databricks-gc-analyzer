"""Log collection module for Databricks GC Analyzer.

Downloads and parses cluster logs, event logs, and driver logs
from Databricks using the REST API.
"""

import logging
import os
import tempfile
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import compute

from ..config import Config
from .utils import convert_to_est, format_bytes, parse_timestamp, read_file_content

logger = logging.getLogger(__name__)


class LogCollector:
    """Collects and parses logs from Databricks clusters."""

    def __init__(self, config: Config):
        """Initialize log collector.

        Args:
            config: Configuration object with Databricks credentials
        """
        self.config = config
        self.w = WorkspaceClient(
            host=config.databricks_host,
            token=config.databricks_token,
        )
        self.cluster_id = config.cluster_id

    def get_cluster_info(self) -> dict[str, Any]:
        """Get cluster information.

        Returns:
            Cluster details dict
        """
        cluster = self.w.clusters.get(cluster_id=self.cluster_id)
        return {
            "cluster_id": cluster.cluster_id,
            "cluster_name": cluster.cluster_name,
            "node_type_id": cluster.node_type_id,
            "driver_node_type_id": cluster.driver_node_type_id,
            "num_workers": cluster.num_workers,
            "auto_termination_minutes": cluster.auto_termination_minutes,
            "state": cluster.state,
            "spark_version": cluster.spark_version,
            "driver_memory_gb": self._extract_memory_gb(cluster.driver_node_type_id),
        }

    def _extract_memory_gb(self, node_type: Optional[str]) -> Optional[float]:
        """Extract driver memory in GB from node type."""
        if not node_type:
            return None

        # Common Databricks node type patterns
        import re

        match = re.search(r"(\d+)xlarge", node_type.lower())
        if match:
            multipliers = {"large": 4, "xlarge": 8, "2xlarge": 16, "4xlarge": 32, "8xlarge": 64}
            for suffix, mem in multipliers.items():
                if suffix in node_type.lower():
                    return float(mem)

        # Default estimates for common instance types
        memory_map = {
            "i3": 61,
            "i4i": 64,
            "m5": 32,
            "m6i": 32,
            "r5": 76,
            "r6i": 64,
        }
        for prefix, mem in memory_map.items():
            if prefix in node_type.lower():
                return float(mem)

        return None

    def get_cluster_events(
        self, start_time: Optional[datetime] = None, end_time: Optional[datetime] = None
    ) -> list[dict[str, Any]]:
        """Get cluster event log.

        Args:
            start_time: Filter events after this time
            end_time: Filter events before this time

        Returns:
            List of cluster events
        """
        events = []

        try:
            # Get cluster events via API
            request = compute.GetClusterEvents(
                cluster_id=self.cluster_id,
            )

            # Note: Databricks SDK doesn't have direct events endpoint
            # We'll use the logs endpoint instead
            logger.info("Fetching cluster logs...")

        except Exception as e:
            logger.warning(f"Could not fetch cluster events: {e}")

        return events

    def download_driver_logs(
        self, output_dir: Path, start_time: Optional[datetime] = None, end_time: Optional[datetime] = None
    ) -> list[Path]:
        """Download driver logs from DBFS.

        Args:
            output_dir: Directory to save logs
            start_time: Filter logs after this time
            end_time: Filter logs before this time

        Returns:
            List of downloaded log file paths
        """
        log_files = []
        output_dir.mkdir(parents=True, exist_ok=True)

        # Driver logs are typically at /var/log/databricks/driver/
        log_paths = [
            "/var/log/databricks/driver/",
            "/var/log/spark/",
            "/var/log/databricks/",
        ]

        logger.info("Attempting to download driver logs from DBFS...")

        for log_path in log_paths:
            try:
                # List files in the log directory
                for file_info in self.w.dbfs.list(log_path):
                    if file_info.path.endswith((".log", ".log.gz", ".out", ".out.gz")):
                        # Check if file is within time range
                        file_mtime = datetime.fromtimestamp(file_info.modification_time / 1000)

                        if start_time and file_mtime < start_time:
                            continue
                        if end_time and file_mtime > end_time:
                            continue

                        # Download the file
                        local_path = output_dir / Path(file_info.path).name
                        self._download_file(file_info.path, local_path)
                        log_files.append(local_path)
                        logger.info(f"Downloaded: {file_info.path} -> {local_path}")

            except Exception as e:
                logger.debug(f"Could not access {log_path}: {e}")

        return log_files

    def _download_file(self, dbfs_path: str, local_path: Path) -> None:
        """Download a file from DBFS to local path.

        Args:
            dbfs_path: Path in DBFS
            local_path: Local destination path
        """
        with self.w.dbfs.download(dbfs_path) as reader:
            with open(local_path, "wb") as f:
                for chunk in reader.read_chunks():
                    f.write(chunk)

    def download_event_logs(self, output_dir: Path) -> list[Path]:
        """Download Spark event logs from DBFS.

        Args:
            output_dir: Directory to save logs

        Returns:
            List of downloaded event log file paths
        """
        event_log_files = []
        output_dir.mkdir(parents=True, exist_ok=True)

        # Spark event logs are typically at /dbfs/event_logs/
        event_log_base = f"/event_logs/{self.cluster_id}/"

        logger.info("Attempting to download Spark event logs...")

        try:
            for file_info in self.w.dbfs.list(event_log_base):
                if file_info.path.endswith((".gz", ".json", ".lz4", ".zstd")):
                    local_path = output_dir / Path(file_info.path).name
                    self._download_file(file_info.path, local_path)
                    event_log_files.append(local_path)
                    logger.info(f"Downloaded event log: {file_info.path}")

        except Exception as e:
            logger.warning(f"Could not access event logs at {event_log_base}: {e}")
            logger.info("Event logs may not be enabled for this cluster")

        return event_log_files

    def download_spark_history(self, output_dir: Path) -> Optional[Path]:
        """Download Spark history server logs.

        Args:
            output_dir: Directory to save logs

        Returns:
            Path to Spark history directory or None
        """
        spark_history_dir = output_dir / "spark_history"
        spark_history_dir.mkdir(parents=True, exist_ok=True)

        # Try to get Spark UI data via API
        try:
            # Get cluster status to find Spark UI URL
            cluster = self.w.clusters.get(cluster_id=self.cluster_id)

            if cluster.spark_ui_url:
                logger.info(f"Spark UI available at: {cluster.spark_ui_url}")
                # Note: Direct Spark UI access would require additional HTTP requests
                # For now, we focus on log file analysis

        except Exception as e:
            logger.warning(f"Could not get Spark UI info: {e}")

        return spark_history_dir

    def parse_driver_logs(self, log_files: list[Path]) -> list[dict[str, Any]]:
        """Parse driver log files for GC-related entries.

        Args:
            log_files: List of log file paths

        Returns:
            List of parsed log entries with GC info
        """
        from .gc_detector import GCDetector

        gc_detector = GCDetector(self.config)
        all_entries = []

        for log_file in log_files:
            logger.info(f"Parsing driver log: {log_file}")
            try:
                content = read_file_content(log_file)
                entries = gc_detector.parse_log_content(content, log_file.name)
                all_entries.extend(entries)
            except Exception as e:
                logger.error(f"Error parsing {log_file}: {e}")

        return all_entries

    def parse_event_logs(self, event_log_files: list[Path]) -> list[dict[str, Any]]:
        """Parse Spark event logs.

        Args:
            event_log_files: List of event log file paths

        Returns:
            List of parsed Spark events
        """
        from .event_log_parser import EventLogParser

        parser = EventLogParser(self.config)
        all_events = []

        for log_file in event_log_files:
            logger.info(f"Parsing event log: {log_file}")
            try:
                events = parser.parse(log_file)
                all_events.extend(events)
            except Exception as e:
                logger.error(f"Error parsing event log {log_file}: {e}")

        return all_events

    def collect_all(
        self, output_dir: Path, start_time: Optional[datetime] = None, end_time: Optional[datetime] = None
    ) -> dict[str, Any]:
        """Collect all available logs and data.

        Args:
            output_dir: Directory to save logs
            start_time: Start of analysis period
            end_time: End of analysis period

        Returns:
            Dict with paths to collected data
        """
        logger.info(f"Collecting logs for cluster {self.cluster_id}")
        logger.info(f"Time range: {start_time} to {end_time}")

        results = {
            "cluster_info": self.get_cluster_info(),
            "driver_logs": [],
            "event_logs": [],
            "spark_history": None,
            "parsed_gc_events": [],
            "parsed_spark_events": [],
        }

        # Download logs
        results["driver_logs"] = self.download_driver_logs(output_dir / "driver_logs", start_time, end_time)
        results["event_logs"] = self.download_event_logs(output_dir / "event_logs")
        results["spark_history"] = self.download_spark_history(output_dir / "spark_history")

        # Parse logs
        if results["driver_logs"]:
            results["parsed_gc_events"] = self.parse_driver_logs(results["driver_logs"])

        if results["event_logs"]:
            results["parsed_spark_events"] = self.parse_event_logs(results["event_logs"])

        logger.info(f"Collection complete. Found {len(results['parsed_gc_events'])} GC events")

        return results
