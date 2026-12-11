package main

import (
	"bufio"
	"bytes"
	"flag"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

type result struct {
	statusCode int
	ttft       time.Duration
	total      time.Duration
	err        error
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p)
	return sorted[idx]
}

func main() {
	url := flag.String("url", "http://localhost:8080/generate", "Gateway endpoint")
	concurrency := flag.Int("c", 20, "Number of concurrent worker goroutines")
	totalReqs := flag.Int("n", 100, "Total requests to send")
	tenants := flag.Int("tenants", 25, "Distinct tenant IDs (use 1 to test 429 rate limiting)")
	maxTokens := flag.Int("max-tokens", 5, "max_tokens per request")
	flag.Parse()

	// Shared HTTP client with connection pooling tuned for concurrency
	client := &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:        *concurrency,
			MaxIdleConnsPerHost: *concurrency,
		},
		Timeout: 30 * time.Second,
	}

	payload := []byte(fmt.Sprintf(
		`{"model":"mock-llama","prompt":"benchmark","max_tokens":%d}`, *maxTokens,
	))

	// Worker-pool pattern: feed request indices into a buffered channel
	jobs := make(chan int, *totalReqs)
	for i := 0; i < *totalReqs; i++ {
		jobs <- i
	}
	close(jobs)

	var (
		mu      sync.Mutex
		results = make([]result, 0, *totalReqs)
		wg      sync.WaitGroup
	)

	suiteStart := time.Now()

	for w := 0; w < *concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for reqNum := range jobs {
				reqStart := time.Now()
				req, err := http.NewRequest(http.MethodPost, *url, bytes.NewReader(payload))
				if err != nil {
					mu.Lock()
					results = append(results, result{err: err})
					mu.Unlock()
					continue
				}
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-Tenant-ID", fmt.Sprintf("bench-tenant-%d", reqNum%*tenants))

				resp, err := client.Do(req)
				if err != nil {
					mu.Lock()
					results = append(results, result{err: err})
					mu.Unlock()
					continue
				}

				// Read SSE stream line-by-line to capture exact End-to-End TTFT on first token
				var ttft time.Duration
				gotFirst := false
				scanner := bufio.NewScanner(resp.Body)
				for scanner.Scan() {
					if !gotFirst && strings.HasPrefix(scanner.Text(), "data: ") {
						ttft = time.Since(reqStart)
						gotFirst = true
					}
				}
				resp.Body.Close()

				mu.Lock()
				results = append(results, result{
					statusCode: resp.StatusCode,
					ttft:       ttft,
					total:      time.Since(reqStart),
				})
				mu.Unlock()
			}
		}()
	}

	wg.Wait()
	elapsed := time.Since(suiteStart)

	// Aggregate status counts and latency percentiles
	statusCounts := make(map[int]int)
	var ttfts []time.Duration
	var totals []time.Duration
	errCount := 0

	for _, r := range results {
		if r.err != nil {
			errCount++
			continue
		}
		statusCounts[r.statusCode]++
		if r.statusCode == http.StatusOK && r.ttft > 0 {
			ttfts = append(ttfts, r.ttft)
			totals = append(totals, r.total)
		}
	}

	sort.Slice(ttfts, func(i, j int) bool { return ttfts[i] < ttfts[j] })
	sort.Slice(totals, func(i, j int) bool { return totals[i] < totals[j] })

	fmt.Printf("\n=== Inference-Mesh Load Benchmark ===\n")
	fmt.Printf("Requests: %d | Concurrency: %d | Elapsed: %.2fs | Throughput: %.1f req/s\n",
		*totalReqs, *concurrency, elapsed.Seconds(), float64(*totalReqs)/elapsed.Seconds())
	fmt.Printf("Statuses: 200=%d | 429=%d | 503=%d | NetworkErrors=%d\n",
		statusCounts[200], statusCounts[429], statusCounts[503], errCount)
	if len(ttfts) > 0 {
		fmt.Printf("TTFT   -> p50: %dms | p95: %dms | p99: %dms\n",
			percentile(ttfts, 0.50).Milliseconds(),
			percentile(ttfts, 0.95).Milliseconds(),
			percentile(ttfts, 0.99).Milliseconds())
		fmt.Printf("Total  -> p50: %dms | p95: %dms | p99: %dms\n",
			percentile(totals, 0.50).Milliseconds(),
			percentile(totals, 0.95).Milliseconds(),
			percentile(totals, 0.99).Milliseconds())
	}
}
