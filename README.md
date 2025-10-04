# GoKafkaProxy

A high-performance Kafka protocol proxy service implemented in Go that acts as an intermediary between Kafka clients and brokers. The proxy enables seamless communication between clients running outside Docker containers and Kafka brokers running inside Docker, with intelligent hostname transformation, protocol handling, and advanced load balancing.

## Architecture

```mermaid
graph TB
    subgraph "Client Environment"
        KC[Kafka Clients]
        KP[Kafka Producers]
        KCon[Kafka Consumers]
    end
    
    subgraph "GoKafkaProxy"
        subgraph "Network Layer"
            SS[Socket Server :9098]
            TLS[TLS Handler]
        end
        
        subgraph "Processing Layer"
            RH[Request Handler]
            RT[Request Transformers]
            RespT[Response Transformers]
            LB[Load Balancer]
        end
        
        subgraph "Support Services"
            Config[Configuration Manager]
            Metrics[Metrics Service :8080]
            Health[Health Monitor]
            RL[Rate Limiter]
        end
    end
    
    subgraph "Kafka Cluster"
        B1[Kafka Broker 1]
        B2[Kafka Broker 2]
        B3[Kafka Broker N]
    end
    
    KC --> SS
    KP --> SS
    KCon --> SS
    
    SS --> RH
    RH --> RL
    RL --> LB
    LB --> RT
    RT --> B1
    RT --> B2
    RT --> B3
    
    B1 --> RespT
    B2 --> RespT
    B3 --> RespT
    RespT --> SS
    
    Config --> SS
    Metrics --> RH
    Health --> LB
```

## Key Features

- **Protocol Proxy**: Full Kafka wire protocol implementation with request/response handling
- **Advanced Load Balancing**: Multiple strategies including round-robin, least connections, weighted, health-based, and random selection
- **Hostname Transformation**: Automatically transforms internal broker hostnames to external addresses
- **Connection Management**: Maintains persistent connections between clients and brokers with intelligent pooling
- **Concurrent Processing**: Handles multiple client connections simultaneously using Go routines
- **Rate Limiting**: Comprehensive multi-dimensional rate limiting with token bucket algorithm
- **Health Monitoring**: Built-in health checks and metrics exposition with broker health tracking
- **Docker Integration**: Seamless bridge between containerized and non-containerized environments
- **Zero Configuration**: Works out-of-the-box with sensible defaults

## Load Balancing Strategies

### Available Strategies

1. **Round Robin** (`round_robin`)
   - Distributes requests evenly across all healthy brokers
   - Simple and fair distribution
   - Best for uniform broker capacity

2. **Least Connections** (`least_connections`)
   - Routes requests to the broker with fewest active connections
   - Optimal for varying request processing times
   - Automatically adapts to broker performance

3. **Weighted Round Robin** (`weighted_round_robin`)
   - Distributes requests based on broker capacity weights
   - Allows prioritization of more powerful brokers
   - Configurable weights per broker

4. **Health-Based** (`health_based`)
   - Routes only to healthy brokers with preference for best performance
   - Combines health status with connection count
   - Automatic failover for unhealthy brokers

5. **Random** (`random`)
   - Selects brokers randomly for simple distribution
   - Good for testing and development
   - Minimal overhead

### Load Balancer Configuration

```yaml
load_balancer:
  # Load balancing strategy
  strategy: "round_robin"  # round_robin, least_connections, weighted_round_robin, health_based, random
  
  # Enable health checking
  health_check: true
  check_interval: "30s"
  
  # Broker-specific settings
  brokers:
    "broker1:9092":
      weight: 100          # Weight for weighted strategies
      max_connections: 50  # Connection limit per broker
      priority: 1          # Priority level (1=highest)
    "broker2:9092":
      weight: 200          # Higher weight = more requests
      max_connections: 100
      priority: 1
  
  # Advanced settings
  advanced:
    health_check_timeout: "5s"
    failure_threshold: 3      # Failed checks before unhealthy
    success_threshold: 2      # Successful checks before healthy
    sticky_sessions: false    # Route same client to same broker
    connection_pooling: true  # Enable connection pooling
    metrics_enabled: true     # Collect load balancer metrics
```

## Technology Stack

- **Language**: Go 1.24+
- **Core Libraries**:
  - Standard `net` package for TCP socket handling
  - `encoding/binary` for Kafka protocol parsing
  - `context` for graceful shutdown and timeout management
  - `sync/atomic` for thread-safe load balancer operations
- **Configuration**: Viper for YAML/environment variable support
- **Monitoring**: Prometheus metrics integration with load balancer statistics
- **Consumer Lag Monitoring**: Burrow v1.9.4 for real-time consumer lag tracking
- **Infrastructure**: Terraform modules for AWS deployment
- **Testing**: Comprehensive test suite with mock implementations
- **Containerization**: Docker and Docker Compose

## Project Structure

```
.
├── cmd/
│   └── gokafkaproxy/
│       └── main.go              # Application entry point
├── internal/
│   ├── auth/                    # Authentication services
│   ├── broker/                  # Broker connection management
│   ├── config/                  # Configuration management
│   ├── health/                  # Health monitoring
│   ├── kafka/                   # Kafka protocol implementation
│   ├── loadbalancer/           # Load balancing strategies and algorithms
│   │   ├── balancer.go         # Main load balancer implementation
│   │   ├── adapter.go          # Broker client adapters
│   │   └── balancer_test.go    # Comprehensive test suite
│   ├── metrics/                # Metrics collection
│   ├── ratelimit/              # Rate limiting and throttling
│   ├── server/                 # Socket server implementation
│   ├── transform/              # Request/response transformers
│   └── util/                   # Utility functions
├── terraform/
│   ├── modules/
│   │   ├── infrastructure/     # VPC, security groups, IAM
│   │   ├── observability/      # Prometheus, Grafana monitoring
│   │   └── services/
│   │       ├── burrow/         # Consumer lag monitoring
│   │       ├── kafka-proxy/    # Proxy service deployment
│   │       ├── msk-cluster/    # Managed Kafka service
│   │       └── self-managed-kafka/ # Self-managed Kafka cluster
│   ├── main.tf                 # Main infrastructure configuration
│   └── variables.tf            # Infrastructure variables
├── scripts/
│   ├── producer.go             # Test producer client
│   ├── consumer.go             # Test consumer client
│   ├── test-producer.sh        # Producer test script
│   ├── test-consumer.sh        # Consumer test script
│   └── e2e-test.sh            # End-to-end test script
├── test/
│   ├── config/                 # Test configurations
│   └── performance/            # Performance tests
├── docker-compose.yml          # Local development environment
├── Dockerfile                  # Production container image
├── Makefile                   # Build and test automation
└── README.md                  # This file
```

## Getting Started

### Prerequisites

- Go 1.24+ 
- Docker with Compose support (Docker Desktop, Finch, etc.)
- Terraform >= 1.0 (for infrastructure deployment)
- AWS CLI configured (for cloud deployment)
- Make (optional, for build automation)

### Quick Start

1. **Clone the repository**:
   ```bash
   git clone https://github.com/your-org/gokafkaproxy
   cd gokafkaproxy
   ```

2. **Start the development environment**:
   ```bash
   # Using Docker Compose
   docker-compose up -d
   
   # Or using Finch
   finch compose up -d
   ```

3. **Create test topics**:
   ```bash
   # Create test topic
   ./scripts/create-topics.sh
   ```

4. **Test the proxy with load balancing**:
   ```bash
   # Test producer with round-robin load balancing
   ./scripts/test-producer.sh
   
   # Test consumer
   ./scripts/test-consumer.sh
   
   # Monitor load balancer metrics
   curl http://localhost:8080/metrics | grep load_balancer
   ```

### Cloud Deployment

1. **Deploy infrastructure with Burrow monitoring**:
   ```bash
   cd terraform
   
   # Configure variables
   cat > terraform.tfvars << EOF
   deployment_type = "self-managed"
   enable_burrow = true
   enable_observability = true
   key_pair_name = "your-key-pair"
   EOF
   
   # Deploy
   terraform init
   terraform plan
   terraform apply
   ```

2. **Access monitoring endpoints**:
   ```bash
   # Get Burrow endpoints
   terraform output burrow_endpoints
   
   # Monitor consumer lag
   curl http://$(terraform output -raw burrow_endpoints | jq -r '.[0]')/burrow/admin
   ```

### Running Locally (Development)

1. **Build the application**:
   ```bash
   go build -o gokafkaproxy cmd/gokafkaproxy/main.go
   ```

2. **Start Kafka broker**:
   ```bash
   docker-compose up -d broker
   ```

3. **Run the proxy with load balancing**:
   ```bash
   KAFKA_BROKERS=localhost:9092 ./gokafkaproxy
   ```

## Testing

### Unit Tests

Run unit tests for load balancer and other components:

```bash
# Run all unit tests
go test ./...

# Run load balancer tests specifically
go test ./internal/loadbalancer/

# Run tests with coverage
go test -cover ./internal/loadbalancer/

# Run benchmarks
go test -bench=. ./internal/loadbalancer/
```

### Load Balancer Testing

The load balancer includes comprehensive tests for all strategies:

```bash
# Test specific load balancing strategy
go test -run TestRoundRobinBalancer ./internal/loadbalancer/
go test -run TestLeastConnectionsBalancer ./internal/loadbalancer/
go test -run TestWeightedRoundRobinBalancer ./internal/loadbalancer/

# Test concurrent access
go test -run TestConcurrentAccess ./internal/loadbalancer/

# Benchmark different strategies
go test -bench=BenchmarkRoundRobinSelection ./internal/loadbalancer/
go test -bench=BenchmarkLeastConnectionsSelection ./internal/loadbalancer/
```

### Integration Tests

Run integration tests with real Kafka broker:

```bash
# Start test environment
docker-compose up -d

# Run integration tests
go test ./test/integration/

# Or use the script
./scripts/e2e-test.sh
```

## Configuration

### Environment Variables

- `KAFKA_BROKERS`: Comma-separated list of Kafka broker addresses (default: `localhost:9092`)
- `SERVER_PORT`: Proxy server port (default: `9098`)
- `METRICS_PORT`: Metrics server port (default: `8080`)
- `LOG_LEVEL`: Logging level (default: `info`)

**Note**: When `KAFKA_BROKERS` is set via environment variable, auto-mapping is automatically enabled for multi-broker setups.

### Configuration File

Create `config.yaml` for advanced configuration:

```yaml
server:
  port: 9098
  read_timeout: 30s
  write_timeout: 30s

kafka:
  brokers:
    - "localhost:9092"
    - "localhost:9093"
    - "localhost:9094"
  connect_timeout: 10s
  
  # Automatic hostname mapping for multi-broker setups
  auto_mapping:
    enabled: true
    patterns:
      - "broker%d:9092"      # Docker Compose
      - "kafka-%d:9092"      # Kubernetes
      - "%s-broker-%d:9092"  # Cloud providers
  
  # Manual hostname mapping (overrides auto-mapping)
  hostname_mapping:
    "internal-broker:9092": "external-broker:9092"

load_balancer:
  strategy: "round_robin"
  health_check: true
  check_interval: "30s"

rate_limit:
  enabled: true
  global:
    bytes_per_second: 1000000000
    transactions_per_second: 100000

monitoring:
  metrics_port: 8080
```

## Load Balancer Metrics

The load balancer exposes detailed Prometheus metrics:

```promql
# Total broker selections by strategy and broker
load_balancer_selections_total{strategy="round_robin",broker_id="broker1"}

# Failed broker selections
load_balancer_selection_failures_total{error="no_brokers_available"}

# Average selection time
load_balancer_selection_duration_seconds

# Broker health status
load_balancer_broker_health{broker_id="broker1",status="healthy"}

# Connection count per broker
load_balancer_broker_connections{broker_id="broker1"}

# Load balancer statistics
load_balancer_total_requests
load_balancer_failed_selections
```

## Monitoring

### Health Check

```bash
curl http://localhost:8080/health
```

### Load Balancer Metrics

```bash
# View all load balancer metrics
curl http://localhost:8080/metrics | grep load_balancer

# Check broker selection distribution
curl -s http://localhost:8080/metrics | grep load_balancer_selections_total

# Monitor broker health
curl -s http://localhost:8080/metrics | grep load_balancer_broker_health
```

### Consumer Lag Monitoring

Burrow provides real-time consumer lag monitoring:

```bash
# Check consumer groups
curl http://burrow-ip:8000/burrow/admin/consumers/local

# Get consumer lag for specific group
curl http://burrow-ip:8000/burrow/admin/consumers/local/my-group/lag

# Monitor all consumer groups
curl http://burrow-ip:8000/burrow/admin/consumers
```

### Logs

The proxy outputs structured logs including load balancer decisions:

```bash
# View proxy logs with load balancer information
docker-compose logs -f gokafkaproxy | grep -E "(broker_selected|load_balancer)"
```

## Usage Examples

### Kafka Clients

Connect any Kafka client to the proxy (load balancing and hostname mapping are transparent):

```bash
# Using kafka-console tools (automatically load balanced)
kafka-console-producer --bootstrap-server localhost:9098 --topic my-topic
kafka-console-consumer --bootstrap-server localhost:9098 --topic my-topic --from-beginning

# Administrative operations
kafka-topics.sh --list --bootstrap-server localhost:9098
kafka-topics.sh --create --topic test --bootstrap-server localhost:9098 --partitions 3
kafka-consumer-groups.sh --list --bootstrap-server localhost:9098
```

### Application Integration

```go
// Go client example using segmentio/kafka-go
// Load balancing happens transparently at the proxy level
writer := &kafka.Writer{
    Addr:     kafka.TCP("localhost:9098"),
    Topic:    "my-topic",
    Balancer: &kafka.LeastBytes{},
}

reader := kafka.NewReader(kafka.ReaderConfig{
    Brokers: []string{"localhost:9098"},
    Topic:   "my-topic",
    GroupID: "my-group",
})
```

## Development

### Building

```bash
# Build binary
make build

# Build Docker image
make docker-build

# Cross-compile for different platforms
GOOS=linux GOARCH=amd64 go build -o gokafkaproxy-linux cmd/gokafkaproxy/main.go
```

### Code Quality

```bash
# Format code
go fmt ./...

# Run linter
golangci-lint run

# Run security scan
gosec ./...

# Test load balancer specifically
go test -v ./internal/loadbalancer/
```

## Performance Considerations

### Load Balancer Performance

- **Round Robin**: O(1) selection time, minimal memory usage
- **Least Connections**: O(n) selection time where n = number of brokers
- **Weighted Round Robin**: O(n) selection time, slightly higher memory usage
- **Health-Based**: O(n) selection time, includes health check overhead
- **Random**: O(1) selection time, minimal overhead

### Benchmarks

```bash
# Run load balancer benchmarks
go test -bench=. ./internal/loadbalancer/

# Example results:
# BenchmarkRoundRobinSelection-8         	10000000	       150 ns/op
# BenchmarkLeastConnectionsSelection-8   	 5000000	       300 ns/op
```

### Scaling Recommendations

- Use **Round Robin** for uniform broker capacity and maximum performance
- Use **Least Connections** for varying request processing times
- Use **Weighted Round Robin** when brokers have different capacities
- Use **Health-Based** for automatic failover requirements
- Enable connection pooling for high-throughput scenarios

## License

MIT License - see [LICENSE](LICENSE) file for details.