package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "network-telemetry/proto"
)

func main() {
	collectorAddr := flag.String("collector", "localhost:50051", "Collector address (host:port)")
	command := flag.String("cmd", "alerts", "Command: alerts, metrics")
	flag.Parse()

	conn, err := grpc.NewClient(*collectorAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close()

	client := pb.NewTelemetryServiceClient(conn)
	ctx := context.Background()

	switch *command {
	case "alerts":
		showAlerts(ctx, client)
	case "metrics":
		showMetrics(ctx, client)
	default:
		log.Fatalf("Unknown command: %s", *command)
	}
}

func showAlerts(ctx context.Context, client pb.TelemetryServiceClient) {
	req := &pb.AlertRequest{
		Severity: pb.AlertSeverity_INFO, // Get all severities
	}
	
	resp, err := client.GetAlerts(ctx, req)
	if err != nil {
		log.Fatalf("Failed to get alerts: %v", err)
	}

	fmt.Println("\n=== Active Alerts ===")
	if len(resp.Alerts) == 0 {
		fmt.Println("No active alerts")
		return
	}

	for _, alert := range resp.Alerts {
		severityStr := alert.Severity.String()
		timestamp := time.Unix(alert.Timestamp, 0).Format(time.RFC3339)
		fmt.Printf("\n[%s] %s\n", severityStr, alert.Message)
		fmt.Printf("  Node: %s\n", alert.NodeId)
		fmt.Printf("  Time: %s\n", timestamp)
		if alert.MetricType != "" {
			fmt.Printf("  Metric: %s (Threshold: %.2f, Actual: %.2f)\n",
				alert.MetricType, alert.ThresholdValue, alert.ActualValue)
		}
	}
}

func showMetrics(ctx context.Context, client pb.TelemetryServiceClient) {
	now := time.Now().Unix()
	req := &pb.AggregationRequest{
		StartTime:       now - 3600, // Last hour
		EndTime:         now,
		AggregationType: pb.AggregationType_AVERAGE,
	}

	resp, err := client.GetAggregatedMetrics(ctx, req)
	if err != nil {
		log.Fatalf("Failed to get metrics: %v", err)
	}

	fmt.Println("\n=== Aggregated Network Metrics ===")
	fmt.Printf("Time Window: %s to %s\n",
		time.Unix(resp.StartTime, 0).Format(time.RFC3339),
		time.Unix(resp.EndTime, 0).Format(time.RFC3339))
	fmt.Printf("Nodes: %d\n\n", resp.NodeCount)

	if resp.Metrics != nil {
		fmt.Println("Overall Metrics:")
		fmt.Printf("  Average Latency: %.2f ms\n", resp.Metrics.AvgLatencyMs)
		fmt.Printf("  Max Latency: %.2f ms\n", resp.Metrics.MaxLatencyMs)
		fmt.Printf("  Min Latency: %.2f ms\n", resp.Metrics.MinLatencyMs)
		fmt.Printf("  Average Packet Loss: %.2f%%\n", resp.Metrics.AvgPacketLossPercent)
		fmt.Printf("  Max Packet Loss: %.2f%%\n", resp.Metrics.MaxPacketLossPercent)
		fmt.Printf("  Total Bytes Sent: %d\n", resp.Metrics.TotalBytesSent)
		fmt.Printf("  Total Bytes Received: %d\n", resp.Metrics.TotalBytesReceived)
		fmt.Printf("  Total Packets Sent: %d\n", resp.Metrics.TotalPacketsSent)
		fmt.Printf("  Total Packets Received: %d\n", resp.Metrics.TotalPacketsReceived)
	}

	if len(resp.NodeMetrics) > 0 {
		fmt.Println("\nPer-Node Metrics:")
		for _, node := range resp.NodeMetrics {
			fmt.Printf("\n  Node: %s\n", node.NodeId)
			if node.Latest != nil {
				fmt.Printf("    Latest Latency: %.2f ms\n", node.Latest.LatencyMs)
				fmt.Printf("    Latest Packet Loss: %.2f%%\n", node.Latest.PacketLossPercent)
				fmt.Printf("    Bytes Sent: %d\n", node.Latest.BytesSent)
				fmt.Printf("    Bytes Received: %d\n", node.Latest.BytesReceived)
			}
			if node.Aggregated != nil {
				fmt.Printf("    Avg Latency: %.2f ms\n", node.Aggregated.AvgLatencyMs)
				fmt.Printf("    Avg Packet Loss: %.2f%%\n", node.Aggregated.AvgPacketLossPercent)
			}
		}
	}
}
