# Databricks GC Analyzer

A comprehensive tool for analyzing garbage collection (GC) issues in Databricks clusters. Identifies the root cause of "Driver is up but is not responsive, likely due to GC" errors and provides actionable recommendations.

## Features

- **GC Event Detection**: Parses driver logs to identify GC pauses, memory pressure events, and driver responsiveness issues
- **Notebook Correlation**: Correlates GC events with running notebooks and Spark jobs at the time of the issue
- **Data Volume Analysis**: Estimates the amount of data being processed when GC events occurred
- **Code Pattern Detection**: Identifies problematic code patterns like `.collect()`, `.toPandas()`, large `groupBy()` operations
- **Comprehensive Reports**: Generates HTML, Markdown, and JSON reports with:
  - EST timestamps for all events
  - Timeline of critical GC events
  - Notebook involvement analysis
  - Data volume context
  - Actionable recommendations

## Installation

```bash
cd databricks-gc-analyzer

# Create virtual environment (optional but recommended)
python -m venv .venv
source .venv/bin/activate  # On macOS/Linux
# or: .venv\Scripts\activate  # On Windows

# Install dependencies
pip install -r requirements.txt
```

## Configuration

Set the following environment variables:

```bash
export DATABRICKS_HOST=https://your-instance.cloud.databricks.com
export DATABRICKS_TOKEN=dapi...your-token-here
export DATABRICKS_CLUSTER_ID=your-cluster-id
```

Or provide them via command-line arguments.

## Usage

### Analyze a Production Cluster

```bash
# Analyze last 7 days (default)
python main.py analyze --cluster-id 1234-567890-abc123

# Analyze specific time range
python main.py analyze \
  --cluster-id 1234-567890-abc123 \
  --start-time "2026-04-20T00:00:00Z" \
  --end-time "2026-04-27T23:59:59Z"

# With explicit credentials
python main.py analyze \
  --cluster-id 1234-567890-abc123 \
  --host https://dbc-xxxx.cloud.databricks.com \
  --token dapi...
```

### Analyze Local Log Files

If you've already downloaded logs:

```bash
python main.py analyze-local --log-dir /path/to/logs
```

### Output

The tool generates reports in `./gc-report/`:

```
gc-report/
├── gc_analysis_report.md    # Human-readable Markdown report
├── gc_analysis_report.html  # Interactive HTML report
├── gc_analysis_data.json    # Machine-readable JSON export
├── driver_logs/             # Downloaded driver logs
└── event_logs/              # Downloaded Spark event logs
```

## Report Contents

### Executive Summary

| Metric | Value |
|--------|-------|
| Total GC Events | Count of all detected GC events |
| Critical Events (>5s) | Events causing >5 second pauses |
| Warning Events (>2s) | Events causing >2 second pauses |
| Total Pause Time | Cumulative GC pause duration |
| Notebooks Affected | Number of notebooks involved |

### Critical Events Timeline

Each critical event includes:
- **Timestamp (EST)**: When the event occurred in Eastern Time
- **Duration**: How long the GC pause lasted
- **Trigger**: What caused the GC (e.g., "Old Gen pressure", "Allocation Failure")
- **Notebook**: Which notebook was executing
- **Memory**: Heap usage before and after GC
- **Data Context**: Amount of data being processed

### Problematic Code Identification

The tool identifies these patterns:

| Pattern | Risk | Recommendation |
|---------|------|----------------|
| `.collect()` | High | Use `.toLocalIterator()` or `.take(n)` |
| `.toPandas()` | High | Use Spark operations or `.limit(n).toPandas()` |
| `.groupBy()` without repartition | Medium | Add `.repartition()` before |
| Large `.join()` | Medium | Use `broadcast()` for small tables |
| Python UDFs | Medium | Use built-in Spark SQL functions |

### Recommendations

The tool provides specific recommendations such as:
- Configuration changes (driver memory, GC settings)
- Code-level fixes for identified patterns
- Data partitioning strategies
- Monitoring suggestions

## How It Works

### 1. Log Collection

The tool downloads logs from Databricks via the REST API:
- **Driver logs**: `/var/log/databricks/driver/` - Contains JVM GC logs
- **Spark event logs**: `/event_logs/{cluster_id}/` - Contains job/stage/task events
- **Cluster info**: Cluster configuration and state

### 2. GC Event Detection

Parses log patterns to identify:
- **Full GC**: `GC pause (G1 Old Generation)`, `StopTheWorld`
- **Young GC**: `GC pause (G1 Young Generation)`
- **Memory Pressure**: `Allocation Failure`, `Concurrent Mode Failure`
- **Driver Issues**: "not responsive", "heartbeat timeout"

### 3. Event Correlation

Cross-references GC events with:
- Running Spark jobs at the time of GC
- Active stages and their data volumes
- Notebook paths and command IDs
- Shuffle read/write and spill metrics

### 4. Report Generation

Generates three report formats:
- **Markdown**: For easy reading and sharing
- **HTML**: Interactive with collapsible sections
- **JSON**: For programmatic access and integration

## Example Output

```
================================================================================
DATABRICKS GC ANALYSIS REPORT
Cluster: production-etl-cluster
Period: 2026-04-20 to 2026-04-27 (EST)
================================================================================

SUMMARY
-------
- Total GC Events: 47
- Critical Pauses (>5s): 12
- Estimated Downtime: 4m 23s
- Most Affected Notebook: /Repos/team/etl/daily_aggregation.py

CRITICAL EVENTS
---------------
[2026-04-27 09:15:32 EST] Full GC - 18.2s pause
  Notebook: /Repos/team/etl/daily_aggregation.py (Command 4582910)
  Job: daily_aggregation_job (ID: 89234)
  Data processed: 4.2 GB input, 1.8 GB shuffle read
  Memory: 15.2GB → 2.1GB (freed 13.1GB)
  Trigger: Old Gen pressure
  Recommendation: Replace .collect() with .toLocalIterator()
```

## Troubleshooting

### "Could not access driver logs"

Driver logs may not be accessible via DBFS if:
- Log retention is disabled
- Cluster was terminated and logs were cleaned up
- Insufficient permissions

**Solution**: Enable persistent logging in cluster configuration or download logs manually from the Databricks UI.

### "No GC events detected"

This could mean:
- GC logging is not enabled at the appropriate level
- The time range doesn't include the problematic period
- Logs are in a different location

**Solution**: Check cluster JVM options include `-Xlog:gc*` or `-verbose:gc`.

### "No notebook correlation data"

Notebook correlation requires Spark event logs to be enabled.

**Solution**: Enable Spark event logging in cluster configuration:
```
--conf spark.eventLog.enabled=true
--conf spark.eventLog.dir=dbfs:/event_logs/
```

## API Usage

You can also use the tool programmatically:

```python
from config import Config
from src.log_collector import LogCollector
from src.gc_detector import GCDetector
from src.notebook_correlator import NotebookCorrelator
from src.report_generator import ReportGenerator
from pathlib import Path

config = Config(
    databricks_host="https://...",
    databricks_token="dapi...",
    cluster_id="1234-567890-abc123",
)

# Collect logs
collector = LogCollector(config)
cluster_info = collector.get_cluster_info()
driver_logs = collector.download_driver_logs(Path("./logs"))

# Detect GC events
detector = GCDetector(config)
gc_events = detector.parse_driver_logs(driver_logs)

# Generate report
reporter = ReportGenerator(config, Path("./report"))
reporter.generate_markdown_report(cluster_info, gc_events, [], {})
```

## Limitations

- **Line-level precision**: Cannot pinpoint exact line numbers without debug symbols
- **Data volume estimates**: Depends on Spark metrics availability
- **Log completeness**: Requires cluster log retention to be enabled
- **Real-time analysis**: Designed for post-mortem analysis, not real-time monitoring

## Contributing

Contributions are welcome! Areas for improvement:
- Additional GC log pattern detection
- More code pattern识别
- Integration with alerting systems (Slack, PagerDuty)
- Real-time monitoring mode

## License

MIT License
