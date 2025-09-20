package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"sync"
	"syscall"
	"time"

	influxdb2 "github.com/influxdata/influxdb-client-go/v2"
	"github.com/influxdata/influxdb-client-go/v2/api"
	"github.com/influxdata/influxdb-client-go/v2/api/write"
)

var metricsChan chan *TimeSeriesMetric

// Time-series metric structure
type TimeSeriesMetric struct {
	Measurement string                 `json:"measurement"` // e.g., "cpu_usage", "memory_usage", "api_latency"
	Tags        map[string]string      `json:"tags"`        // indexed metadata: {"host": "server1", "region": "us-west"}
	Fields      map[string]interface{} `json:"fields"`      // actual values: {"value": 85.2, "count": 10}
	Timestamp   time.Time              `json:"timestamp"`   // when the metric was recorded
}

type Response struct {
	Status string            `json:"status"`
	Metric *TimeSeriesMetric `json:"metric"`
}

// Object pools for better memory management
var (
	metricPool = sync.Pool{
		New: func() any {
			return &TimeSeriesMetric{
				Tags:   make(map[string]string),
				Fields: make(map[string]interface{}),
			}
		},
	}

	responsePool = sync.Pool{
		New: func() any {
			return &Response{
				Status: "",
				Metric: nil,
			}
		},
	}
)

func (m *TimeSeriesMetric) Reset() {
	m.Measurement = ""
	// Clear maps but keep capacity
	for k := range m.Tags {
		delete(m.Tags, k)
	}
	for k := range m.Fields {
		delete(m.Fields, k)
	}
	m.Timestamp = time.Time{}
}

func (r *Response) Reset() {
	r.Status = ""
	r.Metric = nil
}

var (
	influxClient influxdb2.Client
	writeAPI     api.WriteAPIBlocking
	bucket       string
	org          string
)

func processMetric(r *http.Request) (*TimeSeriesMetric, error) {
	// Get object from pool
	m := metricPool.Get().(*TimeSeriesMetric)
	m.Reset()

	if err := json.NewDecoder(r.Body).Decode(m); err != nil {
		metricPool.Put(m)
		return nil, err
	}

	// Set timestamp if not provided
	if m.Timestamp.IsZero() {
		m.Timestamp = time.Now()
	}

	// Validate required fields
	if m.Measurement == "" {
		metricPool.Put(m)
		return nil, fmt.Errorf("measurement is required")
	}

	if len(m.Fields) == 0 {
		metricPool.Put(m)
		return nil, fmt.Errorf("at least one field is required")
	}

	return m, nil
}

func metricHandler(w http.ResponseWriter, r *http.Request) {
	// POST endpoint only
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Parse metric from request body JSON
	m, err := processMetric(r)
	if err != nil {
		http.Error(w, fmt.Sprintf("invalid request body: %v", err), http.StatusBadRequest)
		return
	}

	// Send to processing channel
	select {
	case metricsChan <- m:
	default:
		metricPool.Put(m)
		http.Error(w, "server busy", http.StatusServiceUnavailable)
		return
	}

	// Use pooled response object
	resp := responsePool.Get().(*Response)
	resp.Reset()
	resp.Status = "received"
	resp.Metric = m

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)

	// Return response to pool
	responsePool.Put(resp)
}

type Worker struct {
	ID           int
	ctx          context.Context
	batch        []*TimeSeriesMetric
	batchTimeout time.Duration
}

func processBatch(w *Worker) {
	if len(w.batch) == 0 {
		return
	}

	// Convert metrics to InfluxDB points
	points := make([]*write.Point, 0, len(w.batch))
	
	for _, metric := range w.batch {
		// Create InfluxDB point
		point := write.NewPoint(
			metric.Measurement,
			metric.Tags,
			metric.Fields,
			metric.Timestamp,
		)
		points = append(points, point)
		
		// Return metric to pool
		metricPool.Put(metric)
	}

	// Write batch to InfluxDB
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err := writeAPI.WritePoint(ctx, points...)
	if err != nil {
		log.Printf("Worker %d: Failed to write batch to InfluxDB: %v", w.ID, err)
		return
	}

	log.Printf("Worker %d: Successfully wrote batch of %d points to InfluxDB", w.ID, len(points))

	// Clear the batch
	w.batch = w.batch[:0]
}

func spinWorkers(
	ctx context.Context,
	numWorkers int,
	wg *sync.WaitGroup,
	batchSize int,
	batchTimeout time.Duration,
) {
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		worker := Worker{
			ID:           i,
			ctx:          ctx,
			batch:        make([]*TimeSeriesMetric, 0, batchSize),
			batchTimeout: batchTimeout,
		}
		
		go func(w Worker) {
			defer wg.Done()
			ticker := time.NewTicker(w.batchTimeout)
			defer ticker.Stop()

			for {
				select {
				case m := <-metricsChan:
					w.batch = append(w.batch, m)
					if len(w.batch) >= batchSize {
						processBatch(&w)
						ticker.Reset(w.batchTimeout)
					}
				case <-ticker.C:
					processBatch(&w)
				case <-w.ctx.Done():
					// Process final batch before shutting down
					processBatch(&w)
					log.Printf("Worker %d: Shutting down", w.ID)
					return
				}
			}
		}(worker)
	}
}

func main() {
	// Optimize Go runtime for high throughput
	runtime.GOMAXPROCS(runtime.NumCPU())

	// InfluxDB configuration
	influxURL := os.Getenv("INFLUX_URL")
	if influxURL == "" {
		influxURL = "http://localhost:8086"
	}

	influxToken := os.Getenv("INFLUX_TOKEN")
	if influxToken == "" {
		influxToken = "my-super-secret-auth-token"
	}

	org = os.Getenv("INFLUX_ORG")
	if org == "" {
		org = "my-org"
	}

	bucket = os.Getenv("INFLUX_BUCKET")
	if bucket == "" {
		bucket = "my-bucket"
	}

	// Create InfluxDB client
	influxClient = influxdb2.NewClient(influxURL, influxToken)
	writeAPI = influxClient.WriteAPIBlocking(org, bucket)

	// Test connection
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	
	health, err := influxClient.Health(ctx)
	if err != nil {
		log.Fatalf("Failed to connect to InfluxDB: %v", err)
	}
	log.Printf("Connected to InfluxDB. Status: %s", health.Status)

	numWorkers := runtime.NumCPU() * 2
	var wg sync.WaitGroup
	ctx, cancelWorkers := context.WithCancel(context.Background())
	defer cancelWorkers()

	// Create buffered channel for metrics
	metricsChan = make(chan *TimeSeriesMetric, 100000)

	// Start worker routines
	spinWorkers(ctx, numWorkers, &wg, 1000, 5*time.Millisecond)

	fmt.Println("Time-series metrics server started on :8080")

	// Setup HTTP server
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", metricHandler)
	
	// Health check endpoint
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"status": "healthy"})
	})

	server := &http.Server{
		Addr:    ":8080",
		Handler: mux,
		// Optimize timeouts for high throughput
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
		ReadHeaderTimeout: 2 * time.Second,
		// Disable HTTP/2 for maximum performance
		TLSNextProto: make(map[string]func(*http.Server, *tls.Conn, http.Handler)),
	}

	// Graceful shutdown
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-c
		fmt.Println("Shutting down server...")
		
		// Stop accepting new requests
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer shutdownCancel()
		server.Shutdown(shutdownCtx)

		// Stop workers and wait for them to finish
		cancelWorkers()
		close(metricsChan)
		wg.Wait()

		// Close InfluxDB client
		influxClient.Close()
		
		fmt.Println("Server shutdown complete")
		os.Exit(0)
	}()

	log.Fatal(server.ListenAndServe())
}