package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"time"
	"uuid"
)

const (
	chURL       = "http://localhost:8123/"
	chUser      = "clickhouse"
	chPassword  = "clickhouse"
	chDB        = "default"
	totalEvents = 1_000_000
	concurrency = 1_000
)

type chEvent struct {
	ID         string         `json:"id"`
	Name       string         `json:"name"`
	UserID     string         `json:"user_id"`
	ClientTime string         `json:"client_time"`
	ServerTime string         `json:"server_time"`
	IP         string         `json:"ip"`
	UserAgent  string         `json:"user_agent"`
	UserOS     string         `json:"user_os"`
	UserDevice string         `json:"user_device"`
	Properties map[string]any `json:"properties"`
}

var (
	eventNames = []string{"banner_clicked", "page_view", "button_pressed", "purchase"}
	osList     = []string{"Linux", "macOS", "Windows", "iOS", "Android"}
	devices    = []string{"Desktop", "Mobile", "Tablet"}
)

func makePayload() []byte {
	now := time.Now().UTC().Format(time.RFC3339)
	ev := chEvent{
		ID:         uuid.New().String(),
		Name:       eventNames[rand.IntN(len(eventNames))],
		UserID:     fmt.Sprintf("user_%d", rand.IntN(1000)+1),
		ClientTime: now,
		ServerTime: now,
		IP:         fmt.Sprintf("192.168.1.%d", rand.IntN(254)+1),
		UserAgent:  "Mozilla/5.0 (Test)",
		UserOS:     osList[rand.IntN(len(osList))],
		UserDevice: devices[rand.IntN(len(devices))],
		Properties: map[string]any{"source": "direct_test", "value": rand.IntN(100)},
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

	params := url.Values{}
	params.Set("database", chDB)
	params.Set("query", "INSERT INTO events FORMAT JSONEachRow")
	targetURL := chURL + "?" + params.Encode()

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

	fmt.Printf("Start direct writeing to ClickHouse: %d events, concurrency=%d\n", totalEvents, concurrency)
	startAll := time.Now()

	for range concurrency {
		wg.Go(func() {
			for range jobs {
				req, _ := http.NewRequest(http.MethodPost, targetURL, bytes.NewReader(makePayload()))
				if chUser != "" {
					req.SetBasicAuth(chUser, chPassword)
				}

				t0 := time.Now()
				resp, err := client.Do(req)
				elapsed := time.Since(t0)

				var key string
				if err != nil {
					key = fmt.Sprintf("Error: %v", err)
				} else {
					_ = resp.Body.Close()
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
	printReport("Direct ClickHouse", time.Since(startAll), latencies, stats)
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
