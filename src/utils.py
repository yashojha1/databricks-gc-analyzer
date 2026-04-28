"""Utility functions for Databricks GC Analyzer."""

import gzip
import json
import re
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

import pytz


def parse_timestamp(timestamp_str: str, source_tz: str = "UTC") -> datetime:
    """Parse timestamp string to datetime object.

    Args:
        timestamp_str: Timestamp string in various formats
        source_tz: Source timezone of the timestamp

    Returns:
        Parsed datetime object
    """
    # Common Databricks/Spark timestamp formats
    formats = [
        "%Y-%m-%dT%H:%M:%S.%fZ",
        "%Y-%m-%dT%H:%M:%SZ",
        "%Y-%m-%d %H:%M:%S.%f",
        "%Y-%m-%d %H:%M:%S",
        "%Y/%m/%d %H:%M:%S",
        "%b %d, %Y %I:%M:%S %p",
    ]

    for fmt in formats:
        try:
            dt = datetime.strptime(timestamp_str.strip(), fmt)
            return pytz.timezone(source_tz).localize(dt) if dt.tzinfo is None else dt
        except ValueError:
            continue

    # Try parsing Unix timestamp (milliseconds)
    try:
        ts = int(timestamp_str)
        if ts > 1e12:  # Milliseconds
            ts = ts / 1000
        return datetime.fromtimestamp(ts, tz=pytz.UTC)
    except (ValueError, OSError):
        pass

    raise ValueError(f"Unable to parse timestamp: {timestamp_str}")


def convert_to_est(dt: datetime) -> datetime:
    """Convert datetime to EST timezone.

    Args:
        dt: Datetime object (assumed UTC if naive)

    Returns:
        Datetime in EST/EDT timezone
    """
    if dt.tzinfo is None:
        dt = pytz.UTC.localize(dt)

    est = pytz.timezone("US/Eastern")
    return dt.astimezone(est)


def format_bytes(num_bytes: float) -> str:
    """Format bytes as human-readable string.

    Args:
        num_bytes: Number of bytes

    Returns:
        Formatted string (e.g., "2.4 GB")
    """
    for unit in ["B", "KB", "MB", "GB", "TB"]:
        if abs(num_bytes) < 1024.0:
            return f"{num_bytes:.1f} {unit}"
        num_bytes /= 1024.0
    return f"{num_bytes:.1f} PB"


def format_duration(ms: float) -> str:
    """Format duration in milliseconds to human-readable string.

    Args:
        ms: Duration in milliseconds

    Returns:
        Formatted string (e.g., "12.3s" or "1m 23s")
    """
    if ms < 1000:
        return f"{ms:.0f}ms"
    elif ms < 60000:
        return f"{ms / 1000:.1f}s"
    else:
        minutes = int(ms / 60000)
        seconds = (ms % 60000) / 1000
        return f"{minutes}m {seconds:.0f}s"


def read_file_content(file_path: Path) -> str:
    """Read file content, handling gzip compression.

    Args:
        file_path: Path to file

    Returns:
        File content as string
    """
    if file_path.suffix == ".gz":
        with gzip.open(file_path, "rt", encoding="utf-8", errors="replace") as f:
            return f.read()
    else:
        with open(file_path, "r", encoding="utf-8", errors="replace") as f:
            return f.read()


def parse_json_line(line: str) -> Optional[dict[str, Any]]:
    """Parse a JSON line, returning None on failure.

    Args:
        line: JSON string

    Returns:
        Parsed dict or None
    """
    try:
        return json.loads(line.strip())
    except (json.JSONDecodeError, AttributeError):
        return None


def extract_memory_value(text: str, pattern: str) -> Optional[float]:
    """Extract memory value from text using pattern.

    Args:
        text: Text to search
        pattern: Regex pattern with capture group

    Returns:
        Memory value in bytes or None
    """
    match = re.search(pattern, text, re.IGNORECASE)
    if match:
        value_str = match.group(1)
        # Handle various memory formats
        multipliers = {
            "B": 1,
            "KB": 1024,
            "MB": 1024**2,
            "GB": 1024**3,
            "TB": 1024**4,
        }
        for suffix, mult in multipliers.items():
            if suffix in value_str.upper():
                try:
                    num = float(re.sub(r"[^\d.]", "", value_str))
                    return num * mult
                except ValueError:
                    pass
        # Try as plain number
        try:
            return float(value_str)
        except ValueError:
            pass
    return None


def find_notebook_path(log_content: str) -> Optional[str]:
    """Extract notebook path from log content.

    Args:
        log_content: Log text to search

    Returns:
        Notebook path or None
    """
    patterns = [
        r"notebook[=:\s]+([^\s\n]+\.py)",
        r"notebook[=:\s]+([^\s\n]+\.scala)",
        r"notebook[=:\s]+([^\s\n]+\.ipynb)",
        r"Running notebook ([^\s\n]+)",
        r"Executing ([^\s\n]+\.py)",
        r"spark\.databricks\.notebook\.path[=:]\s*([^\s\n,}]+)",
    ]

    for pattern in patterns:
        match = re.search(pattern, log_content, re.IGNORECASE)
        if match:
            return match.group(1).strip('"\'')

    return None


def extract_command_id(log_content: str) -> Optional[str]:
    """Extract command ID from log content.

    Args:
        log_content: Log text to search

    Returns:
        Command ID or None
    """
    patterns = [
        r"command[=:\s]+([A-Za-z0-9]+)",
        r"commandId[=:\s]+([A-Za-z0-9]+)",
        r"commandId[=:]\s*\"([^\"]+)\"",
    ]

    for pattern in patterns:
        match = re.search(pattern, log_content, re.IGNORECASE)
        if match:
            return match.group(1)

    return None
