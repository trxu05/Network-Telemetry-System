package main

import (
	"flag"
	"log"

	"network-telemetry/internal/collector"
)

func main() {
	port := flag.String("port", "50051", "Port to listen on")
	flag.Parse()

	c := collector.NewCollector()
	
	log.Printf("Starting Network Telemetry Collector on port %s", *port)
	if err := c.StartServer(*port); err != nil {
		log.Fatalf("Failed to start server: %v", err)
	}
}
