# Distributed Network Telemetry System

A production-ready distributed telemetry system built with Go and gRPC for collecting, aggregating, and streaming real-time network performance metrics from multiple nodes.

## Features

- **Push-based Streaming Telemetry**: Real-time metrics streaming using gRPC bidirectional streams
- **Multi-node Support**: Collect metrics from multiple distributed nodes simultaneously
- **Comprehensive Metrics**: 
  - Latency (average, P50, P95, P99 percentiles)
  - Packet loss percentage
  - Traffic statistics (bytes/packets sent/received)
- **Aggregation Engine**: Time-window based metric aggregation with support for multiple aggregation types
- **Alerting System**: Automatic failure detection and alerting for:
  - High latency thresholds
  - High packet loss
  - Node health (missing heartbeats)
- **Observability**: Built-in logging and metrics querying for operational debugging

## Architecture

```
┌─────────────┐     gRPC Stream     ┌──────────────┐
│   Agent 1   │────────────────────>│              │
└─────────────┘                      │   Collector  │
                                     │   Service    │
┌─────────────┐     gRPC Stream     │              │
│   Agent 2   │────────────────────>│  (Centralized│
└─────────────┘                      │   Aggregator)│
                                     │              │
┌─────────────┐     gRPC Stream     │              │
│   Agent N   │────────────────────>│              │
└─────────────┘                      └──────────────┘
                                            │
                                            │ gRPC
                                            ▼
                                     ┌──────────────┐
                                     │   Client     │
                                     │  (Query UI)  │
                                     └──────────────┘
```

## Components

### Collector Service
Centralized service that:
- Receives streaming metrics from multiple agents
- Aggregates metrics across nodes and time windows
- Generates alerts based on configurable thresholds
- Provides query APIs for metrics and alerts

### Agent Service
Lightweight service that runs on each network node:
- Collects network performance metrics (latency, packet loss, traffic stats)
- Streams metrics to the collector via gRPC
- Handles reconnection logic for reliability

### Client Tool
Command-line tool for:
- Querying aggregated metrics
- Viewing active alerts
- Operational debugging

## Prerequisites

- Go 1.21 or later
- Protocol Buffers compiler (`protoc`)
- gRPC Go plugins

### Installing Protocol Buffers

**macOS:**
```bash
brew install protobuf
```

**Linux:**
```bash
sudo apt-get update
sudo apt-get install -y protobuf-compiler
```

## Building

1. Install dependencies:
```bash
make deps
```

2. Generate protobuf code and build:
```bash
make build
```

This will create binaries in the `bin/` directory:
- `bin/collector` - Collector service
- `bin/agent` - Agent service
- `bin/client` - Client tool

## Running

### 1. Start the Collector

```bash
make run-collector
# Or directly:
./bin/collector -port 50051
```

The collector will start listening on port 50051 (default).

### 2. Start Agents

In separate terminals, start multiple agents:

```bash
# Terminal 2
./bin/agent -node-id node-1 -collector localhost:50051

# Terminal 3
./bin/agent -node-id node-2 -collector localhost:50051

# Terminal 4
./bin/agent -node-id node-3 -collector localhost:50051
```

### 3. Query Metrics and Alerts

```bash
# View active alerts
./bin/client -collector localhost:50051 -cmd alerts

# View aggregated metrics
./bin/client -collector localhost:50051 -cmd metrics
```

## Usage Examples

### Viewing Alerts

```bash
$ ./bin/client -collector localhost:50051 -cmd alerts

=== Active Alerts ===

[CRITICAL] High latency detected: 125.50ms exceeds threshold of 100.00ms
  Node: node-1
  Time: 2024-01-15T10:30:45Z
  Metric: latency (Threshold: 100.00, Actual: 125.50)

[CRITICAL] High packet loss detected: 8.50% exceeds threshold of 5.00%
  Node: node-2
  Time: 2024-01-15T10:31:12Z
  Metric: packet_loss (Threshold: 5.00, Actual: 8.50)
```

### Viewing Aggregated Metrics

```bash
$ ./bin/client -collector localhost:50051 -cmd metrics

=== Aggregated Network Metrics ===
Time Window: 2024-01-15T09:30:00Z to 2024-01-15T10:30:00Z
Nodes: 3

Overall Metrics:
  Average Latency: 45.23 ms
  Max Latency: 125.50 ms
  Min Latency: 18.30 ms
  Average Packet Loss: 1.25%
  Max Packet Loss: 8.50%
  Total Bytes Sent: 1250000000
  Total Bytes Received: 1890000000
  Total Packets Sent: 1250000
  Total Packets Received: 1890000

Per-Node Metrics:
  Node: node-1
    Latest Latency: 52.10 ms
    Latest Packet Loss: 0.5%
    Bytes Sent: 450000000
    Bytes Received: 680000000
    Avg Latency: 48.20 ms
    Avg Packet Loss: 0.8%
```

## Configuration

### Alert Thresholds

Default thresholds can be modified in `internal/collector/collector.go`:

```go
latencyThresholdMs:        100.0,  // 100ms
packetLossThresholdPercent: 5.0,    // 5%
```

### Metrics Collection Interval

Agent reports metrics every 5 seconds by default. Modify in `internal/agent/agent.go`:

```go
ticker := time.NewTicker(5 * time.Second)
```

## API Reference

### gRPC Service

The system exposes a gRPC service with the following methods:

- `StreamMetrics(stream MetricReport) returns (stream MetricAck)` - Bidirectional stream for pushing metrics
- `GetAggregatedMetrics(AggregationRequest) returns (AggregatedMetrics)` - Query aggregated metrics
- `GetAlerts(AlertRequest) returns (AlertResponse)` - Query active alerts

See `proto/telemetry.proto` for complete API definitions.

## Development

### Project Structure

```
.
├── cmd/
│   ├── collector/    # Collector service main
│   ├── agent/        # Agent service main
│   └── client/       # Client tool main
├── internal/
│   ├── collector/    # Collector implementation
│   └── agent/        # Agent implementation
├── proto/            # Protocol buffer definitions
└── Makefile          # Build automation
```

### Running Tests

```bash
make test
```

### Regenerating Protobuf Code

```bash
make proto
```

## Design Decisions

1. **Push-based Architecture**: Agents push metrics to the collector, enabling real-time monitoring without polling overhead
2. **gRPC Streaming**: Bidirectional streams provide efficient, low-latency communication
3. **In-memory Storage**: For demonstration purposes, metrics are stored in memory. Production systems would use persistent storage
4. **Thread-safe Design**: Collector uses mutexes to safely handle concurrent metric updates from multiple agents

## Production Considerations

For production deployment, consider:

- **Persistent Storage**: Replace in-memory storage with a time-series database (e.g., InfluxDB, TimescaleDB)
- **Service Discovery**: Add service discovery for dynamic agent registration
- **Authentication**: Implement mTLS or API keys for secure communication
- **Metrics Retention**: Implement configurable retention policies
- **Horizontal Scaling**: Add load balancing for multiple collector instances
- **Monitoring**: Add Prometheus metrics and distributed tracing

## License

MIT License

## Author

Distributed Network Telemetry System - Demonstrates expertise in Go, gRPC, Linux, and Distributed Systems
