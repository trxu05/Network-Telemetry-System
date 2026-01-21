package collector

import (
	"context"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"

	pb "network-telemetry/proto"
)

// Collector manages telemetry data from multiple nodes
type Collector struct {
	pb.UnimplementedTelemetryServiceServer
	
	mu            sync.RWMutex
	nodeMetrics   map[string][]*pb.NetworkMetrics // node_id -> metrics history
	nodeTimestamps map[string]int64                // node_id -> last update time
	alerts        []*pb.Alert
	alertIDCounter int64
	
	// Alert thresholds
	latencyThresholdMs      float64
	packetLossThresholdPercent float64
	trafficThresholdBytes   int64
}

// NewCollector creates a new collector instance
func NewCollector() *Collector {
	return &Collector{
		nodeMetrics:   make(map[string][]*pb.NetworkMetrics),
		nodeTimestamps: make(map[string]int64),
		alerts:        make([]*pb.Alert, 0),
		// Default thresholds
		latencyThresholdMs:        100.0,  // 100ms
		packetLossThresholdPercent: 5.0,   // 5%
		trafficThresholdBytes:      1000000000, // 1GB
	}
}

// StreamMetrics handles streaming metrics from agents
func (c *Collector) StreamMetrics(stream pb.TelemetryService_StreamMetricsServer) error {
	var nodeID string
	
	for {
		report, err := stream.Recv()
		if err != nil {
			if err.Error() == "EOF" {
				log.Printf("Agent %s disconnected", nodeID)
				return nil
			}
			return err
		}
		
		nodeID = report.NodeId
		
		// Store metrics
		c.mu.Lock()
		if c.nodeMetrics[nodeID] == nil {
			c.nodeMetrics[nodeID] = make([]*pb.NetworkMetrics, 0)
		}
		c.nodeMetrics[nodeID] = append(c.nodeMetrics[nodeID], report.Metrics)
		
		// Keep only last 1000 metrics per node
		if len(c.nodeMetrics[nodeID]) > 1000 {
			c.nodeMetrics[nodeID] = c.nodeMetrics[nodeID][len(c.nodeMetrics[nodeID])-1000:]
		}
		
		c.nodeTimestamps[nodeID] = report.Timestamp
		
		// Check for alerts
		c.checkAlerts(nodeID, report.Metrics)
		c.mu.Unlock()
		
		// Send acknowledgment
		ack := &pb.MetricAck{
			NodeId:    nodeID,
			Timestamp: time.Now().Unix(),
			Success:   true,
			Message:   "Metrics received",
		}
		
		if err := stream.Send(ack); err != nil {
			return err
		}
		
		log.Printf("Received metrics from node %s: latency=%.2fms, packet_loss=%.2f%%, bytes_sent=%d",
			nodeID, report.Metrics.LatencyMs, report.Metrics.PacketLossPercent, report.Metrics.BytesSent)
	}
}

// GetAggregatedMetrics returns aggregated metrics for a time window
func (c *Collector) GetAggregatedMetrics(ctx context.Context, req *pb.AggregationRequest) (*pb.AggregatedMetrics, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	
	startTime := req.StartTime
	endTime := req.EndTime
	if endTime == 0 {
		endTime = time.Now().Unix()
	}
	if startTime == 0 {
		startTime = endTime - 3600 // Default to last hour
	}
	
	nodeIDs := req.NodeIds
	if len(nodeIDs) == 0 {
		// Get all node IDs
		for id := range c.nodeMetrics {
			nodeIDs = append(nodeIDs, id)
		}
	}
	
	aggregated := &pb.AggregatedMetrics{
		StartTime: startTime,
		EndTime:   endTime,
		NodeCount: int32(len(nodeIDs)),
		Metrics:   &pb.AggregatedNetworkMetrics{},
		NodeMetrics: make([]*pb.NodeMetrics, 0),
	}
	
	var totalLatency, totalPacketLoss float64
	var latencyCount, packetLossCount int
	var maxLatency, minLatency float64 = 0, 1e9
	var maxPacketLoss float64 = 0
	
	var totalBytesSent, totalBytesReceived int64
	var totalPacketsSent, totalPacketsReceived int64
	
	// Aggregate metrics for each node
	for _, nodeID := range nodeIDs {
		metrics := c.nodeMetrics[nodeID]
		if len(metrics) == 0 {
			continue
		}
		
		nodeAgg := &pb.AggregatedNetworkMetrics{}
		var nodeLatencySum, nodePacketLossSum float64
		var nodeLatencyCount, nodePacketLossCount int
		var nodeMaxLatency, nodeMinLatency float64 = 0, 1e9
		
		// Use latest metric for node-level aggregation
		latest := metrics[len(metrics)-1]
		
		for _, m := range metrics {
			if m.LatencyMs > 0 {
				nodeLatencySum += m.LatencyMs
				nodeLatencyCount++
				if m.LatencyMs > nodeMaxLatency {
					nodeMaxLatency = m.LatencyMs
				}
				if m.LatencyMs < nodeMinLatency {
					nodeMinLatency = m.LatencyMs
				}
			}
			if m.PacketLossPercent >= 0 {
				nodePacketLossSum += m.PacketLossPercent
				nodePacketLossCount++
			}
			
			nodeAgg.TotalBytesSent += m.BytesSent
			nodeAgg.TotalBytesReceived += m.BytesReceived
			nodeAgg.TotalPacketsSent += m.PacketsSent
			nodeAgg.TotalPacketsReceived += m.PacketsReceived
		}
		
		if nodeLatencyCount > 0 {
			nodeAgg.AvgLatencyMs = nodeLatencySum / float64(nodeLatencyCount)
			nodeAgg.MaxLatencyMs = nodeMaxLatency
			nodeAgg.MinLatencyMs = nodeMinLatency
		}
		if nodePacketLossCount > 0 {
			nodeAgg.AvgPacketLossPercent = nodePacketLossSum / float64(nodePacketLossCount)
			if nodeAgg.AvgPacketLossPercent > maxPacketLoss {
				maxPacketLoss = nodeAgg.AvgPacketLossPercent
			}
		}
		
		totalLatency += nodeAgg.AvgLatencyMs
		totalPacketLoss += nodeAgg.AvgPacketLossPercent
		latencyCount++
		packetLossCount++
		
		if nodeAgg.MaxLatencyMs > maxLatency {
			maxLatency = nodeAgg.MaxLatencyMs
		}
		if nodeAgg.MinLatencyMs < minLatency {
			minLatency = nodeAgg.MinLatencyMs
		}
		
		totalBytesSent += nodeAgg.TotalBytesSent
		totalBytesReceived += nodeAgg.TotalBytesReceived
		totalPacketsSent += nodeAgg.TotalPacketsSent
		totalPacketsReceived += nodeAgg.TotalPacketsReceived
		
		aggregated.NodeMetrics = append(aggregated.NodeMetrics, &pb.NodeMetrics{
			NodeId:      nodeID,
			Latest:      latest,
			Aggregated:  nodeAgg,
		})
	}
	
	// Calculate overall aggregates
	if latencyCount > 0 {
		aggregated.Metrics.AvgLatencyMs = totalLatency / float64(latencyCount)
		aggregated.Metrics.MaxLatencyMs = maxLatency
		aggregated.Metrics.MinLatencyMs = minLatency
	}
	if packetLossCount > 0 {
		aggregated.Metrics.AvgPacketLossPercent = totalPacketLoss / float64(packetLossCount)
		aggregated.Metrics.MaxPacketLossPercent = maxPacketLoss
	}
	
	aggregated.Metrics.TotalBytesSent = totalBytesSent
	aggregated.Metrics.TotalBytesReceived = totalBytesReceived
	aggregated.Metrics.TotalPacketsSent = totalPacketsSent
	aggregated.Metrics.TotalPacketsReceived = totalPacketsReceived
	
	return aggregated, nil
}

// GetAlerts returns current active alerts
func (c *Collector) GetAlerts(ctx context.Context, req *pb.AlertRequest) (*pb.AlertResponse, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	
	var filteredAlerts []*pb.Alert
	
	// Filter by severity if specified (INFO means show all severities)
	for _, alert := range c.alerts {
		// If severity is INFO (default), show all; otherwise filter by severity
		severityMatch := req.Severity == pb.AlertSeverity_INFO || alert.Severity == req.Severity
		
		if !severityMatch {
			continue
		}
		
		// Filter by node IDs if specified
		if len(req.NodeIds) > 0 {
			nodeMatch := false
			for _, nodeID := range req.NodeIds {
				if alert.NodeId == nodeID {
					nodeMatch = true
					break
				}
			}
			if !nodeMatch {
				continue
			}
		}
		
		filteredAlerts = append(filteredAlerts, alert)
	}
	
	// Keep only recent alerts (last hour)
	recentAlerts := make([]*pb.Alert, 0)
	cutoff := time.Now().Unix() - 3600
	for _, alert := range filteredAlerts {
		if alert.Timestamp > cutoff {
			recentAlerts = append(recentAlerts, alert)
		}
	}
	
	return &pb.AlertResponse{Alerts: recentAlerts}, nil
}

// checkAlerts evaluates metrics and generates alerts
func (c *Collector) checkAlerts(nodeID string, metrics *pb.NetworkMetrics) {
	now := time.Now().Unix()
	
	// Check latency threshold
	if metrics.LatencyMs > c.latencyThresholdMs {
		alert := &pb.Alert{
			Id:            fmt.Sprintf("alert-%d", c.alertIDCounter),
			NodeId:        nodeID,
			Severity:      pb.AlertSeverity_CRITICAL,
			Message:       fmt.Sprintf("High latency detected: %.2fms exceeds threshold of %.2fms", metrics.LatencyMs, c.latencyThresholdMs),
			Timestamp:     now,
			MetricType:    "latency",
			ThresholdValue: c.latencyThresholdMs,
			ActualValue:   metrics.LatencyMs,
		}
		c.alerts = append(c.alerts, alert)
		c.alertIDCounter++
		log.Printf("ALERT: %s", alert.Message)
	}
	
	// Check packet loss threshold
	if metrics.PacketLossPercent > c.packetLossThresholdPercent {
		alert := &pb.Alert{
			Id:            fmt.Sprintf("alert-%d", c.alertIDCounter),
			NodeId:        nodeID,
			Severity:      pb.AlertSeverity_CRITICAL,
			Message:       fmt.Sprintf("High packet loss detected: %.2f%% exceeds threshold of %.2f%%", metrics.PacketLossPercent, c.packetLossThresholdPercent),
			Timestamp:     now,
			MetricType:    "packet_loss",
			ThresholdValue: c.packetLossThresholdPercent,
			ActualValue:   metrics.PacketLossPercent,
		}
		c.alerts = append(c.alerts, alert)
		c.alertIDCounter++
		log.Printf("ALERT: %s", alert.Message)
	}
	
	// Check for node failure (no updates for 30 seconds)
	lastUpdate := c.nodeTimestamps[nodeID]
	if now-lastUpdate > 30 {
		alert := &pb.Alert{
			Id:         fmt.Sprintf("alert-%d", c.alertIDCounter),
			NodeId:     nodeID,
			Severity:   pb.AlertSeverity_WARNING,
			Message:    fmt.Sprintf("Node %s has not reported metrics for %d seconds", nodeID, now-lastUpdate),
			Timestamp:  now,
			MetricType: "node_health",
		}
		c.alerts = append(c.alerts, alert)
		c.alertIDCounter++
	}
	
	// Keep only last 1000 alerts
	if len(c.alerts) > 1000 {
		c.alerts = c.alerts[len(c.alerts)-1000:]
	}
}

// StartServer starts the gRPC server
func (c *Collector) StartServer(port string) error {
	lis, err := net.Listen("tcp", ":"+port)
	if err != nil {
		return fmt.Errorf("failed to listen: %v", err)
	}
	
	s := grpc.NewServer()
	pb.RegisterTelemetryServiceServer(s, c)
	
	log.Printf("Collector server listening on port %s", port)
	return s.Serve(lis)
}
