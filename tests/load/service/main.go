package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"slices"
	"sync"
	"time"
	"uuid"
)

const (
	serviceURL  = "http://127.0.0.1:8080/api/v1/events"
	totalEvents = 1_000_000
	concurrency = 1_000
)

type apiEvent struct {
	ID         string         `json:"id"`
	Name       string         `json:"name"`
	UserID     string         `json:"user_id"`
	ClientTime string         `json:"client_time"`
	Properties map[string]any `json:"properties"`
}

type apiError struct {
	Error   string `json:"error"`
	Message string `json:"message"`
}

var eventNames = []string{"banner_clicked", "page_view", "button_pressed", "purchase"}

func makePayload() []byte {
	ev := apiEvent{
		ID:         uuid.New().String(),
		Name:       eventNames[rand.IntN(len(eventNames))],
		UserID:     fmt.Sprintf("user_%d", rand.IntN(1000)+1),
		ClientTime: time.Now().UTC().Format(time.RFC3339),
		Properties: map[string]any{"source": "service_test", "value": rand.IntN(100)},
	}
	data, _ := json.Marshal(ev)
	return data
}

func main() {
	client := &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        concurrency,
			MaxIdleConnsPerHost: concurrency,
		},
	}

	var (
		mu        sync.Mutex
		stats     = make(map[string]int)
		latencies = make([]time.Duration, 0, totalEvents)
		wg        sync.WaitGroup
		jobs      = make(chan struct{}, totalEvents)
	)

	for range totalEvents {
		jobs <- struct{}{}
	}
	close(jobs)

	fmt.Printf("Start writing to Hopper Service: %d events, concurrency=%d\n", totalEvents, concurrency)
	startAll := time.Now()

	for range concurrency {
		wg.Go(func() {
			for range jobs {
				t0 := time.Now()
				resp, err := client.Post(serviceURL, "application/json", bytes.NewReader(makePayload()))
				elapsed := time.Since(t0)

				var key string
				if err != nil {
					key = fmt.Sprintf("Error: %v", err)
				} else {
					resp.Body.Close()
					key = resp.Status
				}

				mu.Lock()
				stats[key]++
				latencies = append(latencies, elapsed)
				mu.Unlock()
			}
		})
	}

	wg.Wait()
	printReport("Hopper Service", time.Since(startAll), latencies, stats)
}

func printReport(name string, total time.Duration, latencies []time.Duration, stats map[string]int) {
	slices.Sort(latencies)
	fmt.Printf("\n--- Results (%s) ---\n", name)
	fmt.Printf("Time: %.2f сек | RPS: %.1f\n", total.Seconds(), float64(len(latencies))/total.Seconds())
	if n := len(latencies); n > 0 {
		fmt.Printf(
			"Latency (ms): p50=%.1f, p95=%.1f, p99=%.1f\n",
			float64(latencies[n*50/100].Microseconds())/1000,
			float64(latencies[n*95/100].Microseconds())/1000,
			float64(latencies[n*99/100].Microseconds())/1000,
		)
	}
	fmt.Println("Statuses:")
	for k, v := range stats {
		fmt.Printf("  %s: %d\n", k, v)
	}
}
