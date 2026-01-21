.PHONY: proto build collector agent client clean run-collector run-agent test

# Proto generation
proto:
	@echo "Generating protobuf code..."
	@mkdir -p proto
	@go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
	@go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
	@protoc --go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		proto/telemetry.proto

# Build all binaries
build: proto
	@echo "Building collector..."
	@go build -o bin/collector ./cmd/collector
	@echo "Building agent..."
	@go build -o bin/agent ./cmd/agent
	@echo "Building client..."
	@go build -o bin/client ./cmd/client

# Build individual components
collector: proto
	@go build -o bin/collector ./cmd/collector

agent: proto
	@go build -o bin/agent ./cmd/agent

client: proto
	@go build -o bin/client ./cmd/client

# Run collector
run-collector: collector
	@./bin/collector -port 50051

# Run agent (requires collector to be running)
run-agent: agent
	@./bin/agent -node-id node-1 -collector localhost:50051

# Clean build artifacts
clean:
	@rm -rf bin/
	@rm -f proto/*.pb.go

# Install dependencies
deps:
	@go mod download
	@go mod tidy

# Run tests
test:
	@go test ./...

# Install protoc dependencies (macOS)
install-deps-mac:
	@brew install protobuf

# Install protoc dependencies (Linux)
install-deps-linux:
	@sudo apt-get update && sudo apt-get install -y protobuf-compiler
