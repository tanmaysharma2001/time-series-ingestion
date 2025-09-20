# High-Performance Time-Series Data Ingestion Pipeline

A blazing-fast Go-based HTTP server for ingesting time-series metrics into InfluxDB. Capable of handling **60,000+ requests per second** with sub-millisecond latency.

## Features

- **High Throughput**: 60k+ RPS with optimized memory management
- **Low Latency**: Sub-millisecond response times (0.8ms average)
- **Batch Processing**: Configurable batching for efficient database writes
- **Worker Pool**: Concurrent processing with automatic load balancing
- **Memory Efficient**: Object pooling to minimize GC pressure
- **Graceful Shutdown**: Clean shutdown with data persistence
- **Health Monitoring**: Built-in health check endpoint

## Quick Start

### Prerequisites
- Go 1.19+
- InfluxDB 2.x running locally or remotely

### Installation

```bash
git clone github.com/tanmaysharma2001/time-series-ingestion
cd time-series-pipeline
go mod tidy
go build -o metrics-server
```

### Configuration

Set environment variables (optional):

```bash
export INFLUX_URL="http://localhost:8086"
export INFLUX_TOKEN="your-influx-token"
export INFLUX_ORG="your-org"
export INFLUX_BUCKET="your-bucket"
```

### Run

```bash
./metrics-server
```

Server starts on `:8080`

## API Usage

### Send Metrics

```bash
curl -X POST http://localhost:8080/metrics \
  -H "Content-Type: application/json" \
  -d '{
    "measurement": "cpu_usage",
    "tags": {
      "host": "server1",
      "region": "us-west"
    },
    "fields": {
      "value": 85.2,
      "cores": 8
    },
    "timestamp": "2024-01-01T12:00:00Z"
  }'
```

### Health Check

```bash
curl http://localhost:8080/health
```

## Performance

Benchmarked with `hey`:

```bash
hey -z 10s -c 50 -m POST -T "application/json" \
    -d '{"measurement":"test","fields":{"value":1}}' \
    http://localhost:8080/metrics
```

**Results:**
- **Throughput**: 60,776 RPS
- **Latency**: 0.8ms avg, 2.2ms p99
- **Error Rate**: 0%

## Configuration

| Environment Variable | Default | Description |
|---------------------|---------|-------------|
| `INFLUX_URL` | `http://localhost:8086` | InfluxDB server URL |
| `INFLUX_TOKEN` | `my-super-secret-auth-token` | InfluxDB authentication token |
| `INFLUX_ORG` | `my-org` | InfluxDB organization |
| `INFLUX_BUCKET` | `my-bucket` | InfluxDB bucket name |

## Architecture

```
HTTP Requests → Buffered Channel → Worker Pool → Batch Writer → InfluxDB
```

- **Object Pooling**: Reuses objects to minimize GC pressure
- **Async Processing**: Non-blocking request handling
- **Batch Writes**: Configurable batch size (default: 1000)
- **Worker Pool**: CPU count × 2 workers by default

## Load Testing

```bash
# Install hey
go install github.com/rakyll/hey@latest

# Run load test
hey -z 30s -c 100 -m POST -T "application/json" \
    -d '{"measurement":"api_requests","tags":{"service":"test"},"fields":{"count":1}}' \
    http://localhost:8080/metrics
```

## License

MIT License