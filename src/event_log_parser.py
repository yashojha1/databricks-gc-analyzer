"""Spark event log parser for Databricks GC Analyzer.

Parses Spark event logs to extract job, stage, and task information
for correlating with GC events.
"""

import gzip
import json
import logging
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

import pytz

from ..config import Config
from .utils import convert_to_est, format_bytes, parse_timestamp, read_file_content

logger = logging.getLogger(__name__)


@dataclass
class SparkJob:
    """Represents a Spark job."""

    job_id: int
    start_time: datetime
    end_time: Optional[datetime] = None
    description: Optional[str] = None
    notebook_path: Optional[str] = None
    command_id: Optional[str] = None
    stage_ids: list[int] = field(default_factory=list)
    status: str = "RUNNING"
    input_bytes: int = 0
    shuffle_read_bytes: int = 0
    shuffle_write_bytes: int = 0

    def to_dict(self) -> dict[str, Any]:
        """Convert to dictionary."""
        return {
            "job_id": self.job_id,
            "start_time": self.start_time.isoformat(),
            "end_time": self.end_time.isoformat() if self.end_time else None,
            "description": self.description,
            "notebook_path": self.notebook_path,
            "command_id": self.command_id,
            "stage_ids": self.stage_ids,
            "status": self.status,
            "input_bytes": format_bytes(self.input_bytes) if self.input_bytes else "0 B",
            "shuffle_read_bytes": format_bytes(self.shuffle_read_bytes) if self.shuffle_read_bytes else "0 B",
            "shuffle_write_bytes": format_bytes(self.shuffle_write_bytes) if self.shuffle_write_bytes else "0 B",
            "duration_ms": (self.end_time - self.start_time).total_seconds() * 1000 if self.end_time else None,
        }


@dataclass
class SparkStage:
    """Represents a Spark stage."""

    stage_id: int
    stage_attempt_id: int = 0
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    name: Optional[str] = None
    num_tasks: int = 0
    status: str = "UNKNOWN"
    input_bytes: int = 0
    shuffle_read_bytes: int = 0
    shuffle_write_bytes: int = 0
    spill_bytes: int = 0
    executor_run_time_ms: int = 0

    def to_dict(self) -> dict[str, Any]:
        """Convert to dictionary."""
        return {
            "stage_id": self.stage_id,
            "stage_attempt_id": self.stage_attempt_id,
            "start_time": self.start_time.isoformat() if self.start_time else None,
            "end_time": self.end_time.isoformat() if self.end_time else None,
            "name": self.name,
            "num_tasks": self.num_tasks,
            "status": self.status,
            "input_bytes": format_bytes(self.input_bytes) if self.input_bytes else "0 B",
            "shuffle_read_bytes": format_bytes(self.shuffle_read_bytes) if self.shuffle_read_bytes else "0 B",
            "shuffle_write_bytes": format_bytes(self.shuffle_write_bytes) if self.shuffle_write_bytes else "0 B",
            "spill_bytes": format_bytes(self.spill_bytes) if self.spill_bytes else "0 B",
            "executor_run_time_ms": self.executor_run_time_ms,
        }


@dataclass
class SparkTask:
    """Represents a Spark task."""

    task_id: int
    stage_id: int
    stage_attempt_id: int = 0
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    status: str = "UNKNOWN"
    executor_id: Optional[str] = None
    host: Optional[str] = None
    input_bytes: int = 0
    shuffle_read_bytes: int = 0
    shuffle_write_bytes: int = 0
    spill_bytes: int = 0
    executor_run_time_ms: int = 0
    gc_time_ms: int = 0
    error: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        """Convert to dictionary."""
        return {
            "task_id": self.task_id,
            "stage_id": self.stage_id,
            "start_time": self.start_time.isoformat() if self.start_time else None,
            "end_time": self.end_time.isoformat() if self.end_time else None,
            "status": self.status,
            "executor_id": self.executor_id,
            "host": self.host,
            "input_bytes": format_bytes(self.input_bytes) if self.input_bytes else "0 B",
            "gc_time_ms": self.gc_time_ms,
            "error": self.error,
        }


class EventLogParser:
    """Parses Spark event logs."""

    def __init__(self, config: Config):
        """Initialize parser.

        Args:
            config: Configuration object
        """
        self.config = config
        self.jobs: dict[int, SparkJob] = {}
        self.stages: dict[int, SparkStage] = {}
        self.tasks: list[SparkTask] = []
        self.executors: dict[str, dict[str, Any]] = {}
        self.notebook_info: dict[str, Any] = {}

    def parse(self, event_log_path: Path) -> list[dict[str, Any]]:
        """Parse a Spark event log file.

        Args:
            event_log_path: Path to event log file

        Returns:
            List of parsed events
        """
        content = read_file_content(event_log_path)
        events = []

        for line in content.split("\n"):
            line = line.strip()
            if not line:
                continue

            event = self._parse_event_line(line)
            if event:
                events.append(event)

        return events

    def _parse_event_line(self, line: str) -> Optional[dict[str, Any]]:
        """Parse a single event log line.

        Args:
            line: JSON event log line

        Returns:
            Parsed event dict or None
        """
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            logger.debug(f"Failed to parse JSON line: {line[:100]}")
            return None

        event_type = event.get("Event", "")

        if event_type == "SparkListenerJobStart":
            return self._handle_job_start(event)
        elif event_type == "SparkListenerJobEnd":
            return self._handle_job_end(event)
        elif event_type == "SparkListenerStageSubmitted":
            return self._handle_stage_submitted(event)
        elif event_type == "SparkListenerStageCompleted":
            return self._handle_stage_completed(event)
        elif event_type == "SparkListenerTaskStart":
            return self._handle_task_start(event)
        elif event_type == "SparkListenerTaskEnd":
            return self._handle_task_end(event)
        elif event_type == "SparkListenerExecutorAdded":
            return self._handle_executor_added(event)
        elif event_type == "SparkListenerLogStart":
            return self._handle_log_start(event)
        elif event_type == "SparkListenerApplicationStart":
            return self._handle_application_start(event)
        elif event_type == "SparkListenerApplicationEnd":
            return self._handle_application_end(event)
        else:
            return {"event_type": event_type, "data": event}

    def _parse_timestamp(self, ts_ms: int) -> datetime:
        """Parse millisecond timestamp to datetime.

        Args:
            ts_ms: Timestamp in milliseconds since epoch

        Returns:
            Datetime object in UTC
        """
        return datetime.fromtimestamp(ts_ms / 1000, tz=pytz.UTC)

    def _extract_notebook_path(self, event: dict[str, Any]) -> Optional[str]:
        """Extract notebook path from event properties.

        Args:
            event: Event dict with properties

        Returns:
            Notebook path or None
        """
        properties = event.get("Properties", {})

        # Check various property formats
        for key in ["spark.databricks.notebook.path", "notebook.path", "spark.notebook.path"]:
            if key in properties:
                return properties[key]

        # Check description field
        description = properties.get("spark.sql.description", "")
        if "notebook" in description.lower():
            import re

            match = re.search(r"notebook[=:\s]+([^\s]+)", description, re.IGNORECASE)
            if match:
                return match.group(1)

        return None

    def _extract_command_id(self, event: dict[str, Any]) -> Optional[str]:
        """Extract command ID from event properties.

        Args:
            event: Event dict with properties

        Returns:
            Command ID or None
        """
        properties = event.get("Properties", {})

        for key in ["spark.databricks.notebook.command.id", "spark.databricks.command.id", "commandId"]:
            if key in properties:
                return properties[key]

        return None

    def _handle_job_start(self, event: dict[str, Any]) -> dict[str, Any]:
        """Handle SparkListenerJobStart event."""
        job_id = event.get("Job ID", 0)
        timestamp_ms = event.get("Timestamp", 0)
        properties = event.get("Properties", {})

        notebook_path = self._extract_notebook_path(event)
        command_id = self._extract_command_id(event)

        # Store job info
        self.jobs[job_id] = SparkJob(
            job_id=job_id,
            start_time=self._parse_timestamp(timestamp_ms),
            description=properties.get("spark.sql.description"),
            notebook_path=notebook_path,
            command_id=command_id,
            stage_ids=event.get("Stage IDs", []),
        )

        # Store notebook info for later correlation
        if notebook_path:
            self.notebook_info[job_id] = {
                "notebook_path": notebook_path,
                "command_id": command_id,
                "description": properties.get("spark.sql.description"),
            }

        return {
            "event_type": "job_start",
            "job_id": job_id,
            "timestamp": self._parse_timestamp(timestamp_ms),
            "notebook_path": notebook_path,
            "command_id": command_id,
            "stage_ids": event.get("Stage IDs", []),
            "raw": event,
        }

    def _handle_job_end(self, event: dict[str, Any]) -> dict[str, Any]:
        """Handle SparkListenerJobEnd event."""
        job_id = event.get("Job ID", 0)
        timestamp_ms = event.get("Timestamp", 0)
        reason = event.get("Reason", "Unknown")

        if job_id in self.jobs:
            self.jobs[job_id].end_time = self._parse_timestamp(timestamp_ms)
            self.jobs[job_id].status = "COMPLETED" if reason == "succeeded" else "FAILED"

        return {
            "event_type": "job_end",
            "job_id": job_id,
            "timestamp": self._parse_timestamp(timestamp_ms),
            "reason": reason,
            "raw": event,
        }

    def _handle_stage_submitted(self, event: dict[str, Any]) -> dict[str, Any]:
        """Handle SparkListenerStageSubmitted event."""
        stage_info = event.get("Stage Info", {})
        stage_id = stage_info.get("Stage ID", 0)

        return {
            "event_type": "stage_submitted",
            "stage_id": stage_id,
            "stage_name": stage_info.get("Stage Name"),
            "num_tasks": stage_info.get("Num Tasks", 0),
            "raw": event,
        }

    def _handle_stage_completed(self, event: dict[str, Any]) -> dict[str, Any]:
        """Handle SparkListenerStageCompleted event."""
        stage_info = event.get("Stage Info", {})
        stage_id = stage_info.get("Stage ID", 0)
        timestamp_ms = event.get("Timestamp", 0)

        # Accumulation metrics
        accumulators = event.get("Accumulables", [])
        input_bytes = 0
        shuffle_read = 0
        shuffle_write = 0
        spill = 0

        for acc in accumulators:
            name = acc.get("Name", "")
            value = acc.get("Value", 0)
            if value is None:
                continue

            try:
                value = int(value)
            except (ValueError, TypeError):
                continue

            if "input bytes" in name.lower():
                input_bytes = value
            elif "shuffle read" in name.lower():
                shuffle_read = value
            elif "shuffle write" in name.lower():
                shuffle_write = value
            elif "spill" in name.lower():
                spill = value

        # Store stage info
        self.stages[stage_id] = SparkStage(
            stage_id=stage_id,
            stage_attempt_id=stage_info.get("Stage Attempt ID", 0),
            start_time=self._parse_timestamp(event.get("Submission Time", 0)),
            end_time=self._parse_timestamp(timestamp_ms),
            name=stage_info.get("Stage Name"),
            num_tasks=stage_info.get("Num Tasks", 0),
            status="COMPLETED" if stage_info.get("Completed", False) else "FAILED",
            input_bytes=input_bytes,
            shuffle_read_bytes=shuffle_read,
            shuffle_write_bytes=shuffle_write,
            spill_bytes=spill,
        )

        return {
            "event_type": "stage_completed",
            "stage_id": stage_id,
            "timestamp": self._parse_timestamp(timestamp_ms),
            "input_bytes": input_bytes,
            "shuffle_read_bytes": shuffle_read,
            "shuffle_write_bytes": shuffle_write,
            "spill_bytes": spill,
            "raw": event,
        }

    def _handle_task_start(self, event: dict[str, Any]) -> dict[str, Any]:
        """Handle SparkListenerTaskStart event."""
        task_info = event.get("Task Info", {})

        return {
            "event_type": "task_start",
            "task_id": task_info.get("Task ID", 0),
            "stage_id": task_info.get("Stage ID", 0),
            "executor_id": task_info.get("Executor ID"),
            "host": task_info.get("Host"),
            "raw": event,
        }

    def _handle_task_end(self, event: dict[str, Any]) -> dict[str, Any]:
        """Handle SparkListenerTaskEnd event."""
        task_info = event.get("Task Info", {})
        task_metrics = event.get("Task Metrics", {})

        task = SparkTask(
            task_id=task_info.get("Task ID", 0),
            stage_id=task_info.get("Stage ID", 0),
            stage_attempt_id=task_info.get("Stage Attempt ID", 0),
            status=task_info.get("Task Status", "UNKNOWN"),
            executor_id=task_info.get("Executor ID"),
            host=task_info.get("Host"),
            input_bytes=task_metrics.get("Input Metrics Bytes Read", 0),
            shuffle_read_bytes=task_metrics.get("Shuffle Remote Bytes Read", 0),
            shuffle_write_bytes=task_metrics.get("Shuffle Bytes Written", 0),
            spill_bytes=task_metrics.get("Shuffle Spill Bytes", 0),
            executor_run_time_ms=task_metrics.get("Executor Run Time", 0),
            gc_time_ms=task_metrics.get("JVM GC Time", 0),
            error=task_info.get("Error", ""),
        )

        self.tasks.append(task)

        return {
            "event_type": "task_end",
            "task_id": task.task_id,
            "stage_id": task.stage_id,
            "status": task.status,
            "gc_time_ms": task.gc_time_ms,
            "executor_run_time_ms": task.executor_run_time_ms,
            "error": task.error,
            "raw": event,
        }

    def _handle_executor_added(self, event: dict[str, Any]) -> dict[str, Any]:
        """Handle SparkListenerExecutorAdded event."""
        executor_id = event.get("Executor ID", "")
        executor_info = event.get("Executor Info", {})

        self.executors[executor_id] = {
            "host": executor_info.get("Executor Host"),
            "log_url": executor_info.get("Executor Log URL"),
            "is_alive": executor_info.get("Is Alive", True),
            "added_time": self._parse_timestamp(event.get("Timestamp", 0)),
        }

        return {
            "event_type": "executor_added",
            "executor_id": executor_id,
            "host": executor_info.get("Executor Host"),
            "raw": event,
        }

    def _handle_log_start(self, event: dict[str, Any]) -> dict[str, Any]:
        """Handle SparkListenerLogStart event."""
        return {
            "event_type": "log_start",
            "spark_version": event.get("Spark Version"),
            "raw": event,
        }

    def _handle_application_start(self, event: dict[str, Any]) -> dict[str, Any]:
        """Handle SparkListenerApplicationStart event."""
        return {
            "event_type": "application_start",
            "app_name": event.get("App Name"),
            "app_id": event.get("App ID"),
            "timestamp": self._parse_timestamp(event.get("Timestamp", 0)),
            "user": event.get("Spark User"),
            "raw": event,
        }

    def _handle_application_end(self, event: dict[str, Any]) -> dict[str, Any]:
        """Handle SparkListenerApplicationEnd event."""
        return {
            "event_type": "application_end",
            "timestamp": self._parse_timestamp(event.get("Timestamp", 0)),
            "raw": event,
        }

    def get_jobs_running_at_time(
        self, timestamp: datetime
    ) -> list[SparkJob]:
        """Get jobs that were running at a specific time.

        Args:
            timestamp: Time to check

        Returns:
            List of jobs running at that time
        """
        running_jobs = []
        for job in self.jobs.values():
            if job.start_time <= timestamp:
                if job.end_time is None or job.end_time > timestamp:
                    running_jobs.append(job)
        return running_jobs

    def get_stages_running_at_time(
        self, timestamp: datetime
    ) -> list[SparkStage]:
        """Get stages that were running at a specific time.

        Args:
            timestamp: Time to check

        Returns:
            List of stages running at that time
        """
        running_stages = []
        for stage in self.stages.values():
            if stage.start_time and stage.start_time <= timestamp:
                if stage.end_time is None or stage.end_time > timestamp:
                    running_stages.append(stage)
        return running_stages

    def get_correlation_data(
        self, gc_events: list[Any]
    ) -> list[dict[str, Any]]:
        """Correlate GC events with Spark job/stage data.

        Args:
            gc_events: List of GCEvent objects

        Returns:
            List of correlation data dicts
        """
        correlations = []

        for gc_event in gc_events:
            gc_time = gc_event.timestamp

            # Find running jobs and stages
            running_jobs = self.get_jobs_running_at_time(gc_time)
            running_stages = self.get_stages_running_at_time(gc_time)

            # Calculate total data being processed
            total_input = sum(s.input_bytes for s in running_stages)
            total_shuffle_read = sum(s.shuffle_read_bytes for s in running_stages)
            total_shuffle_write = sum(s.shuffle_write_bytes for s in running_stages)
            total_spill = sum(s.spill_bytes for s in running_stages)

            # Get task GC time
            task_gc_time = sum(t.gc_time_ms for t in self.tasks)

            correlation = {
                "gc_event": gc_event.to_dict(),
                "running_jobs": [j.to_dict() for j in running_jobs],
                "running_stages": [s.to_dict() for s in running_stages],
                "data_metrics": {
                    "total_input_bytes": format_bytes(total_input) if total_input else "0 B",
                    "total_shuffle_read_bytes": format_bytes(total_shuffle_read) if total_shuffle_read else "0 B",
                    "total_shuffle_write_bytes": format_bytes(total_shuffle_write) if total_shuffle_write else "0 B",
                    "total_spill_bytes": format_bytes(total_spill) if total_spill else "0 B",
                },
                "task_gc_time_ms": task_gc_time,
            }

            correlations.append(correlation)

        return correlations

    def get_summary(self) -> dict[str, Any]:
        """Get summary of parsed event log.

        Returns:
            Summary dict
        """
        total_gc_time = sum(t.gc_time_ms for t in self.tasks)
        total_executor_time = sum(t.executor_run_time_ms for t in self.tasks)

        return {
            "total_jobs": len(self.jobs),
            "total_stages": len(self.stages),
            "total_tasks": len(self.tasks),
            "total_gc_time_ms": total_gc_time,
            "total_executor_time_ms": total_executor_time,
            "gc_percentage": (total_gc_time / total_executor_time * 100) if total_executor_time > 0 else 0,
            "jobs": {jid: j.to_dict() for jid, j in self.jobs.items()},
            "stages": {sid: s.to_dict() for sid, s in self.stages.items()},
            "notebook_info": self.notebook_info,
        }
