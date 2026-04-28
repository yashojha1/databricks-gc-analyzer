"""GC event detection module for Databricks GC Analyzer.

Parses log content to identify GC pauses, memory pressure events,
and driver responsiveness issues.
"""

import re
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Optional

import pytz

from ..config import Config, GC_PATTERNS
from .utils import convert_to_est, extract_memory_value, format_bytes, format_duration, parse_timestamp


class GCType(Enum):
    """Types of GC events."""

    FULL_GC = "full_gc"
    YOUNG_GC = "young_gc"
    MEMORY_PRESSURE = "memory_pressure"
    DRIVER_ISSUE = "driver_issue"
    UNKNOWN = "unknown"


class Severity(Enum):
    """Severity levels for GC events."""

    CRITICAL = "critical"  # > 5s pause or driver unresponsive
    WARNING = "warning"  # > 2s pause
    INFO = "info"  # Normal GC activity


@dataclass
class GCEvent:
    """Represents a detected GC event."""

    timestamp: datetime
    timestamp_est: datetime
    gc_type: GCType
    severity: Severity
    duration_ms: float
    source_file: str
    line_number: Optional[int] = None
    raw_message: str = ""
    memory_before_bytes: Optional[float] = None
    memory_after_bytes: Optional[float] = None
    heap_max_bytes: Optional[float] = None
    trigger: Optional[str] = None
    thread_name: Optional[str] = None
    notebook_path: Optional[str] = None
    command_id: Optional[str] = None
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Convert to dictionary for JSON serialization."""
        return {
            "timestamp": self.timestamp.isoformat(),
            "timestamp_est": self.timestamp_est.strftime("%Y-%m-%d %H:%M:%S %Z"),
            "gc_type": self.gc_type.value,
            "severity": self.severity.value,
            "duration_ms": self.duration_ms,
            "duration_formatted": format_duration(self.duration_ms),
            "source_file": self.source_file,
            "line_number": self.line_number,
            "memory_before": format_bytes(self.memory_before_bytes) if self.memory_before_bytes else None,
            "memory_after": format_bytes(self.memory_after_bytes) if self.memory_after_bytes else None,
            "heap_max": format_bytes(self.heap_max_bytes) if self.heap_max_bytes else None,
            "trigger": self.trigger,
            "thread_name": self.thread_name,
            "notebook_path": self.notebook_path,
            "command_id": self.command_id,
            "raw_message": self.raw_message[:200] if self.raw_message else None,
            "metadata": self.metadata,
        }


class GCDetector:
    """Detects and analyzes GC events from log content."""

    def __init__(self, config: Config):
        """Initialize GC detector.

        Args:
            config: Configuration with thresholds
        """
        self.config = config

        # Compile regex patterns for efficiency
        self._compile_patterns()

        # Timestamp extraction patterns
        self.timestamp_patterns = [
            (r"(\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}[.,]\d{3})", "%Y-%m-%dT%H:%M:%S.%f"),
            (r"(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})", "%Y-%m-%d %H:%M:%S"),
            (r"(\d{2}/\d{2}/\d{4} \d{2}:\d{2}:\d{2})", "%m/%d/%Y %H:%M:%S"),
            (r"\[(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}[.,]?\d*)\]", None),
            (r"^(\d{2}:\d{2}:\d{2}\.\d{3})", None),  # Time only, no date
        ]

        # Duration extraction patterns
        self.duration_patterns = [
            r"pause=(\d+\.?\d*)\s*(ms|s|sec|milliseconds?)",
            r"paused?\s*[:=]?\s*(\d+\.?\d*)\s*(ms|s|sec)",
            r"(\d+\.?\d*)\s*(ms|s|sec)\s*pause",
            r"took\s+(\d+\.?\d*)\s*(ms|s|sec)",
            r"duration[:=]\s*(\d+)",
            r"\[(\d+)\s*ms\]",
        ]

        # Memory extraction patterns
        self.memory_patterns = [
            (r"used[=:]\s*(\d+)", "used"),
            (r"committed[=:]\s*(\d+)", "committed"),
            (r"max[=:]\s*(\d+)", "max"),
            (r"heap\[.*?\]=(\d+)/(\d+)", "heap_ratio"),
            (r"free[=:]\s*(\d+)", "free"),
            (r"before[=:]\s*(\d+)", "before"),
            (r"after[=:]\s*(\d+)", "after"),
        ]

    def _compile_patterns(self) -> None:
        """Compile regex patterns for GC detection."""
        self.compiled_patterns = {}
        for gc_type, patterns in GC_PATTERNS.items():
            self.compiled_patterns[gc_type] = [re.compile(p, re.IGNORECASE) for p in patterns]

    def _extract_timestamp(self, line: str, line_index: int) -> Optional[datetime]:
        """Extract timestamp from a log line.

        Args:
            line: Log line content
            line_index: Line number for relative timestamp calculation

        Returns:
            Parsed timestamp or None
        """
        for pattern, fmt in self.timestamp_patterns:
            match = re.search(pattern, line)
            if match:
                ts_str = match.group(1)
                try:
                    # Handle various timestamp formats
                    if fmt:
                        return parse_timestamp(ts_str)
                    else:
                        # Try standard formats
                        for try_fmt in ["%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S", "%H:%M:%S.%f"]:
                            try:
                                dt = datetime.strptime(ts_str, try_fmt)
                                if try_fmt == "%H:%M:%S.%f":
                                    # Time only - assume today
                                    now = datetime.now()
                                    dt = dt.replace(year=now.year, month=now.month, day=now.day)
                                return pytz.UTC.localize(dt) if dt.tzinfo is None else dt
                            except ValueError:
                                continue
                except Exception:
                    pass

        return None

    def _extract_duration(self, text: str) -> Optional[float]:
        """Extract duration in milliseconds from text.

        Args:
            text: Text containing duration

        Returns:
            Duration in milliseconds or None
        """
        for pattern in self.duration_patterns:
            match = re.search(pattern, text, re.IGNORECASE)
            if match:
                value = float(match.group(1))
                unit = match.group(2).lower() if len(match.groups()) > 1 else "ms"

                # Convert to milliseconds
                if unit in ["s", "sec", "seconds?"]:
                    return value * 1000
                return value

        return None

    def _extract_memory_info(self, text: str) -> dict[str, Optional[float]]:
        """Extract memory information from text.

        Args:
            text: Text containing memory info

        Returns:
            Dict with memory_before, memory_after, heap_max
        """
        result = {
            "memory_before_bytes": None,
            "memory_after_bytes": None,
            "heap_max_bytes": None,
        }

        for pattern, mem_type in self.memory_patterns:
            match = re.search(pattern, text, re.IGNORECASE)
            if match:
                if mem_type == "heap_ratio":
                    # Format: heap[pool]=used/max
                    result["memory_before_bytes"] = float(match.group(1))
                    result["heap_max_bytes"] = float(match.group(2))
                elif mem_type == "before":
                    result["memory_before_bytes"] = float(match.group(1))
                elif mem_type == "after":
                    result["memory_after_bytes"] = float(match.group(1))
                elif mem_type == "max":
                    result["heap_max_bytes"] = float(match.group(1))
                elif mem_type == "used":
                    result["memory_before_bytes"] = float(match.group(1))

        return result

    def _determine_severity(
        self, gc_type: GCType, duration_ms: float, message: str
    ) -> Severity:
        """Determine severity of a GC event.

        Args:
            gc_type: Type of GC event
            duration_ms: Duration in milliseconds
            message: Original log message

        Returns:
            Severity level
        """
        # Check for critical driver issues
        if any(
            p.search(message)
            for p in self.compiled_patterns["driver_issues"]
        ):
            if "not responsive" in message.lower() or "heartbeat timeout" in message.lower():
                return Severity.CRITICAL

        # Check GC duration thresholds
        if duration_ms >= self.config.critical_gc_threshold_ms:
            return Severity.CRITICAL
        if duration_ms >= self.config.warning_gc_threshold_ms:
            return Severity.WARNING

        # Full GC is always at least a warning
        if gc_type == GCType.FULL_GC:
            return Severity.WARNING

        return Severity.INFO

    def _detect_gc_type(self, line: str) -> tuple[GCType, Optional[str]]:
        """Detect the type of GC event from a log line.

        Args:
            line: Log line to analyze

        Returns:
            Tuple of (GCType, matched pattern name)
        """
        # Check patterns in order of specificity
        priority_order = ["full_gc", "driver_issues", "memory_pressure", "young_gc"]

        for gc_type_name in priority_order:
            for pattern in self.compiled_patterns[gc_type_name]:
                if pattern.search(line):
                    if gc_type_name == "driver_issues":
                        return GCType.DRIVER_ISSUE, gc_type_name
                    elif gc_type_name == "full_gc":
                        return GCType.FULL_GC, gc_type_name
                    elif gc_type_name == "memory_pressure":
                        return GCType.MEMORY_PRESSURE, gc_type_name
                    elif gc_type_name == "young_gc":
                        return GCType.YOUNG_GC, gc_type_name

        return GCType.UNKNOWN, None

    def _extract_thread_name(self, line: str) -> Optional[str]:
        """Extract thread name from log line.

        Args:
            line: Log line

        Returns:
            Thread name or None
        """
        patterns = [
            r"\[([^\]]+)\]",  # [Thread-Name]
            r"([A-Za-z_-]+)-?\d+",  # Thread-123
            r"thread[=:]\s*['\"]?([^'\"}\s,]+)",  # thread=Name
        ]

        for pattern in patterns:
            match = re.search(pattern, line)
            if match:
                return match.group(1)

        return None

    def parse_log_content(self, content: str, source_file: str) -> list[GCEvent]:
        """Parse log content for GC events.

        Args:
            content: Log file content
            source_file: Source filename for reference

        Returns:
            List of detected GC events
        """
        events = []
        lines = content.split("\n")

        # Track context for multi-line events
        current_event_start = None
        current_event_lines = []

        for line_index, line in enumerate(lines):
            # Skip empty lines
            if not line.strip():
                continue

            # Check if this line contains any GC-related content
            gc_type, pattern_name = self._detect_gc_type(line)

            if gc_type != GCType.UNKNOWN or pattern_name:
                # This is a GC-related line
                if current_event_start is None:
                    current_event_start = line_index
                    current_event_lines = []

                current_event_lines.append(line)

                # Check if this completes an event (has duration or is standalone)
                duration = self._extract_duration(line)
                if duration or gc_type in [GCType.DRIVER_ISSUE, GCType.MEMORY_PRESSURE]:
                    # Create event from accumulated lines
                    event = self._create_event(
                        lines="\n".join(current_event_lines),
                        gc_type=gc_type,
                        source_file=source_file,
                        line_number=line_index,
                    )
                    if event:
                        events.append(event)

                    # Reset for next event
                    current_event_start = None
                    current_event_lines = []
            elif current_event_lines:
                # Continuation of previous event
                current_event_lines.append(line)

                # Don't let continuations grow too large
                if len(current_event_lines) > 20:
                    # Force create event from what we have
                    event = self._create_event(
                        lines="\n".join(current_event_lines),
                        gc_type=gc_type if gc_type != GCType.UNKNOWN else GCType.UNKNOWN,
                        source_file=source_file,
                        line_number=line_index,
                    )
                    if event:
                        events.append(event)
                    current_event_start = None
                    current_event_lines = []

        # Handle any remaining accumulated lines
        if current_event_lines:
            event = self._create_event(
                lines="\n".join(current_event_lines),
                gc_type=GCType.UNKNOWN,
                source_file=source_file,
                line_number=len(lines) - 1,
            )
            if event:
                events.append(event)

        return events

    def _create_event(
        self, lines: str, gc_type: GCType, source_file: str, line_number: int
    ) -> Optional[GCEvent]:
        """Create a GCEvent from log lines.

        Args:
            lines: Log lines (possibly multi-line)
            gc_type: Detected GC type
            source_file: Source filename
            line_number: Line number in source

        Returns:
            GCEvent or None if no valid event could be created
        """
        # Extract timestamp
        timestamp = None
        for line in lines.split("\n"):
            timestamp = self._extract_timestamp(line, line_number)
            if timestamp:
                break

        if not timestamp:
            # Use a default timestamp if we can't parse one
            timestamp = datetime.now(pytz.UTC)

        # Extract duration
        duration_ms = self._extract_duration(lines)
        if not duration_ms:
            # Default duration based on GC type
            if gc_type == GCType.FULL_GC:
                duration_ms = 1000  # Assume 1s if unknown
            elif gc_type == GCType.YOUNG_GC:
                duration_ms = 100  # Assume 100ms
            elif gc_type == GCType.DRIVER_ISSUE:
                duration_ms = 5000  # Assume critical
            else:
                duration_ms = 500

        # Extract memory info
        memory_info = self._extract_memory_info(lines)

        # Determine severity
        severity = self._determine_severity(gc_type, duration_ms, lines)

        # Extract thread name
        thread_name = self._extract_thread_name(lines)

        # Determine trigger
        trigger = None
        if "System.gc()" in lines:
            trigger = "System.gc() call"
        elif "Concurrent Mode Failure" in lines:
            trigger = "Concurrent Mode Failure"
        elif "Allocation Failure" in lines:
            trigger = "Allocation Failure"
        elif "Old Generation" in lines or "Full" in lines:
            trigger = "Old Gen pressure"
        elif "Young Generation" in lines:
            trigger = "Young Gen allocation"

        # Convert to EST
        timestamp_est = convert_to_est(timestamp)

        return GCEvent(
            timestamp=timestamp,
            timestamp_est=timestamp_est,
            gc_type=gc_type,
            severity=severity,
            duration_ms=duration_ms,
            source_file=source_file,
            line_number=line_number,
            raw_message=lines.strip()[:500],
            memory_before_bytes=memory_info.get("memory_before_bytes"),
            memory_after_bytes=memory_info.get("memory_after_bytes"),
            heap_max_bytes=memory_info.get("heap_max_bytes"),
            trigger=trigger,
            thread_name=thread_name,
        )

    def filter_events(
        self,
        events: list[GCEvent],
        min_severity: Severity = Severity.INFO,
        min_duration_ms: Optional[float] = None,
        gc_types: Optional[list[GCType]] = None,
    ) -> list[GCEvent]:
        """Filter GC events based on criteria.

        Args:
            events: List of events to filter
            min_severity: Minimum severity level
            min_duration_ms: Minimum duration in ms
            gc_types: List of GC types to include

        Returns:
            Filtered list of events
        """
        severity_order = {Severity.INFO: 0, Severity.WARNING: 1, Severity.CRITICAL: 2}
        min_sev_level = severity_order.get(min_severity, 0)

        filtered = []
        for event in events:
            # Check severity
            if severity_order.get(event.severity, 0) < min_sev_level:
                continue

            # Check duration
            if min_duration_ms and event.duration_ms < min_duration_ms:
                continue

            # Check GC type
            if gc_types and event.gc_type not in gc_types:
                continue

            filtered.append(event)

        return filtered

    def get_summary_statistics(self, events: list[GCEvent]) -> dict[str, Any]:
        """Generate summary statistics for GC events.

        Args:
            events: List of GC events

        Returns:
            Dict with summary statistics
        """
        if not events:
            return {"total_events": 0}

        # Filter to only GC events (not driver issues)
        gc_events = [e for e in events if e.gc_type in [GCType.FULL_GC, GCType.YOUNG_GC]]
        critical_events = [e for e in events if e.severity == Severity.CRITICAL]

        total_pause_ms = sum(e.duration_ms for e in gc_events)
        max_pause_ms = max((e.duration_ms for e in gc_events), default=0)
        avg_pause_ms = total_pause_ms / len(gc_events) if gc_events else 0

        full_gc_count = len([e for e in events if e.gc_type == GCType.FULL_GC])
        young_gc_count = len([e for e in events if e.gc_type == GCType.YOUNG_GC])

        return {
            "total_events": len(events),
            "total_gc_events": len(gc_events),
            "critical_events": len(critical_events),
            "warning_events": len([e for e in events if e.severity == Severity.WARNING]),
            "full_gc_count": full_gc_count,
            "young_gc_count": young_gc_count,
            "total_pause_time_ms": total_pause_ms,
            "total_pause_time_formatted": format_duration(total_pause_ms),
            "max_pause_ms": max_pause_ms,
            "max_pause_formatted": format_duration(max_pause_ms),
            "avg_pause_ms": avg_pause_ms,
            "avg_pause_formatted": format_duration(avg_pause_ms),
        }
