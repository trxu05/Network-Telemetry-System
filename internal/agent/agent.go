package agent

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"net"
	"os"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "network-telemetry/proto"
)

// Agent collects and streams network metrics to the collector
type Agent struct {
	nodeID        string
	collectorAddr string
	conn          *grpc.ClientConn
	client        pb.TelemetryServiceClient
	stopCh        chan struct{}
	running       int32
	
	// Metrics state
	lastBytesSent     int64
	lastBytesReceived int64
	lastPacketsSent   int64
	lastPacketsReceived int64
	latencyHistory    []float64
}

// NewAgent creates a new agent instance
func NewAgent(nodeID, collectorAddr string) *Agent {
	return &Agent{
		nodeID:        nodeID,
		collectorAddr: collectorAddr,
		stopCh:        make(chan struct{}),
		latencyHistory: make([]float64, 0),
	}
}

// Start begins collecting and streaming metrics
func (a *Agent) Start() error {
	// Connect to collector
	conn, err := grpc.NewClient(a.collectorAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("failed to connect to collector: %v", err)
	}
	a.conn = conn
	a.client = pb.NewTelemetryServiceClient(conn)
	
	atomic.StoreInt32(&a.running, 1)
	
	// Start metrics collection loop
	go a.collectAndStreamMetrics()
	
	log.Printf("Agent %s started, connected to collector at %s", a.nodeID, a.collectorAddr)
	return nil
}

// Stop stops the agent
func (a *Agent) Stop() {
	atomic.StoreInt32(&a.running, 0)
	close(a.stopCh)
	if a.conn != nil {
		a.conn.Close()
	}
	log.Printf("Agent %s stopped", a.nodeID)
}

// collectAndStreamMetrics continuously collects and streams metrics
func (a *Agent) collectAndStreamMetrics() {
	stream, err := a.client.StreamMetrics(context.Background())
	if err != nil {
		log.Printf("Failed to create stream: %v", err)
		return
	}
	defer stream.CloseSend()
	
	ticker := time.NewTicker(5 * time.Second) // Report every 5 seconds
	defer ticker.Stop()
	
	for {
		select {
		case <-a.stopCh:
			return
		case <-ticker.C:
			if atomic.LoadInt32(&a.running) == 0 {
				return
			}
			
			metrics := a.collectMetrics()
			
			report := &pb.MetricReport{
				NodeId:    a.nodeID,
				Timestamp: time.Now().Unix(),
				Metrics:   metrics,
			}
			
			if err := stream.Send(report); err != nil {
				log.Printf("Failed to send metrics: %v", err)
				// Try to reconnect
				time.Sleep(5 * time.Second)
				stream, err = a.client.StreamMetrics(context.Background())
				if err != nil {
					log.Printf("Failed to reconnect: %v", err)
					return
				}
				continue
			}
			
			// Receive acknowledgment
			ack, err := stream.Recv()
			if err != nil {
				log.Printf("Failed to receive ack: %v", err)
				continue
			}
			
			if ack.Success {
				log.Printf("Metrics sent successfully: %s", ack.Message)
			}
		}
	}
}

// collectMetrics gathers network performance metrics
func (a *Agent) collectMetrics() *pb.NetworkMetrics {
	// Collect real network interface statistics
	stats := a.getNetworkStats()
	
	// Simulate latency measurements (in a real system, this would ping a target)
	latency := a.measureLatency()
	
	// Calculate packet loss (simulated based on network conditions)
	packetLoss := a.calculatePacketLoss()
	
	// Calculate percentiles from latency history
	var p50, p95, p99 float64
	if len(a.latencyHistory) > 0 {
		p50 = a.percentile(a.latencyHistory, 0.50)
		p95 = a.percentile(a.latencyHistory, 0.95)
		p99 = a.percentile(a.latencyHistory, 0.99)
	}
	
	// Update latency history (keep last 100 measurements)
	a.latencyHistory = append(a.latencyHistory, latency)
	if len(a.latencyHistory) > 100 {
		a.latencyHistory = a.latencyHistory[len(a.latencyHistory)-100:]
	}
	
	return &pb.NetworkMetrics{
		LatencyMs:          latency,
		LatencyP50Ms:       p50,
		LatencyP95Ms:       p95,
		LatencyP99Ms:       p99,
		PacketLossPercent:  packetLoss,
		BytesSent:          stats.BytesSent,
		BytesReceived:      stats.BytesReceived,
		PacketsSent:        stats.PacketsSent,
		PacketsReceived:    stats.PacketsReceived,
		InterfaceName:      stats.InterfaceName,
		Metadata: map[string]string{
			"hostname": getHostname(),
			"os":       "linux",
		},
	}
}

// NetworkStats contains network interface statistics
type NetworkStats struct {
	BytesSent      int64
	BytesReceived  int64
	PacketsSent    int64
	PacketsReceived int64
	InterfaceName  string
}

// getNetworkStats retrieves network interface statistics
func (a *Agent) getNetworkStats() NetworkStats {
	// Try to get stats from primary network interface
	// In a real implementation, this would read from /proc/net/dev or use netlink
	// For demonstration, we'll simulate realistic values with incremental changes
	
	// Simulate network traffic growth
	baseBytes := int64(1000000) // 1MB base
	basePackets := int64(1000)
	
	// Add some randomness and growth
	growth := time.Now().Unix() % 1000
	bytesSent := a.lastBytesSent + baseBytes + int64(growth*1000)
	bytesReceived := a.lastBytesReceived + baseBytes + int64(growth*1500)
	packetsSent := a.lastPacketsSent + basePackets + int64(growth*10)
	packetsReceived := a.lastPacketsReceived + basePackets + int64(growth*15)
	
	// Try to get actual interface name
	interfaces, err := net.Interfaces()
	interfaceName := "eth0"
	if err == nil && len(interfaces) > 0 {
		for _, iface := range interfaces {
			if iface.Flags&net.FlagUp != 0 && iface.Flags&net.FlagLoopback == 0 {
				interfaceName = iface.Name
				break
			}
		}
	}
	
	stats := NetworkStats{
		BytesSent:      bytesSent,
		BytesReceived:  bytesReceived,
		PacketsSent:    packetsSent,
		PacketsReceived: packetsReceived,
		InterfaceName:  interfaceName,
	}
	
	// Update last values
	a.lastBytesSent = bytesSent
	a.lastBytesReceived = bytesReceived
	a.lastPacketsSent = packetsSent
	a.lastPacketsReceived = packetsReceived
	
	return stats
}

// measureLatency simulates latency measurement
// In a real system, this would ping a target host
func (a *Agent) measureLatency() float64 {
	// Simulate latency with some variation
	baseLatency := 20.0 // 20ms base latency
	variation := rand.Float64() * 30.0 // 0-30ms variation
	
	// Occasionally simulate high latency (network issues)
	if rand.Float64() < 0.05 { // 5% chance
		variation += 100.0 // Add 100ms spike
	}
	
	return baseLatency + variation
}

// calculatePacketLoss simulates packet loss calculation
func (a *Agent) calculatePacketLoss() float64 {
	// Simulate low packet loss with occasional spikes
	baseLoss := 0.1 // 0.1% base
	variation := rand.Float64() * 0.5
	
	// Occasionally simulate high packet loss
	if rand.Float64() < 0.02 { // 2% chance
		variation += 10.0 // Add 10% spike
	}
	
	return baseLoss + variation
}

// percentile calculates the percentile value from a sorted slice
func (a *Agent) percentile(values []float64, p float64) float64 {
	if len(values) == 0 {
		return 0
	}
	
	// Create a copy and sort
	sorted := make([]float64, len(values))
	copy(sorted, values)
	
	// Simple bubble sort (for small arrays)
	for i := 0; i < len(sorted)-1; i++ {
		for j := 0; j < len(sorted)-i-1; j++ {
			if sorted[j] > sorted[j+1] {
				sorted[j], sorted[j+1] = sorted[j+1], sorted[j]
			}
		}
	}
	
	index := int(float64(len(sorted)) * p)
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	
	return sorted[index]
}

// getHostname returns the system hostname
func getHostname() string {
	hostname, err := os.Hostname()
	if err != nil {
		return "unknown"
	}
	return hostname
}
