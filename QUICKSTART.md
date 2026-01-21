# Quick Start Guide

## Prerequisites

1. Install Go 1.21+
2. Install Protocol Buffers compiler:
   - macOS: `brew install protobuf`
   - Linux: `sudo apt-get install protobuf-compiler`

## Setup

1. **Install dependencies:**
   ```bash
   go mod download
   ```

2. **Generate protobuf code and build:**
   ```bash
   make build
   ```

## Running the System

### Option 1: Manual Start

1. **Start the collector:**
   ```bash
   ./bin/collector -port 50051
   ```

2. **In separate terminals, start agents:**
   ```bash
   # Terminal 2
   ./bin/agent -node-id node-1 -collector localhost:50051
   
   # Terminal 3
   ./bin/agent -node-id node-2 -collector localhost:50051
   ```

3. **Query metrics:**
   ```bash
   ./bin/client -collector localhost:50051 -cmd metrics
   ./bin/client -collector localhost:50051 -cmd alerts
   ```

### Option 2: Demo Script

Run the automated demo:
```bash
./scripts/demo.sh
```

This will start the collector, 3 agents, wait for metrics to accumulate, then display aggregated metrics and alerts.

## What to Expect

- Agents will start streaming metrics every 5 seconds
- Collector will aggregate metrics from all connected nodes
- Alerts will be generated when thresholds are exceeded:
  - Latency > 100ms
  - Packet loss > 5%
  - Node health issues (missing heartbeats)

## Troubleshooting

- **"connection refused"**: Make sure the collector is running before starting agents
- **"protoc not found"**: Install protobuf compiler (see Prerequisites)
- **Build errors**: Run `go mod tidy` to ensure dependencies are correct
