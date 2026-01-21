package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"network-telemetry/internal/agent"
)

func main() {
	nodeID := flag.String("node-id", "", "Unique node identifier (required)")
	collectorAddr := flag.String("collector", "localhost:50051", "Collector address (host:port)")
	flag.Parse()

	if *nodeID == "" {
		// Try to use hostname as node ID
		hostname, err := os.Hostname()
		if err != nil {
			log.Fatalf("node-id is required or hostname must be available")
		}
		*nodeID = hostname
	}

	a := agent.NewAgent(*nodeID, *collectorAddr)
	
	if err := a.Start(); err != nil {
		log.Fatalf("Failed to start agent: %v", err)
	}

	// Wait for interrupt signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	<-sigCh

	log.Println("Shutting down agent...")
	a.Stop()
}
