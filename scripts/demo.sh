#!/bin/bash

# Demo script to run the distributed telemetry system

echo "=== Distributed Network Telemetry System Demo ==="
echo ""

# Check if binaries exist
if [ ! -f "./bin/collector" ] || [ ! -f "./bin/agent" ] || [ ! -f "./bin/client" ]; then
    echo "Building binaries..."
    make build
fi

echo "Starting collector in background..."
./bin/collector -port 50051 > collector.log 2>&1 &
COLLECTOR_PID=$!
sleep 2

echo "Starting 3 agents in background..."
./bin/agent -node-id node-1 -collector localhost:50051 > agent1.log 2>&1 &
AGENT1_PID=$!
sleep 1

./bin/agent -node-id node-2 -collector localhost:50051 > agent2.log 2>&1 &
AGENT2_PID=$!
sleep 1

./bin/agent -node-id node-3 -collector localhost:50051 > agent3.log 2>&1 &
AGENT3_PID=$!
sleep 3

echo ""
echo "Waiting for metrics to accumulate..."
sleep 5

echo ""
echo "=== Querying Aggregated Metrics ==="
./bin/client -collector localhost:50051 -cmd metrics

echo ""
echo "=== Querying Active Alerts ==="
./bin/client -collector localhost:50051 -cmd alerts

echo ""
echo "=== Demo complete ==="
echo "Press Ctrl+C to stop all services"
echo "Or run: kill $COLLECTOR_PID $AGENT1_PID $AGENT2_PID $AGENT3_PID"

# Wait for interrupt
trap "kill $COLLECTOR_PID $AGENT1_PID $AGENT2_PID $AGENT3_PID 2>/dev/null; exit" INT TERM
wait
