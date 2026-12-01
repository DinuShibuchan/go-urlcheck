package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

// DefaultTimeout is the per-request context timeout required for each URL check.
const DefaultTimeout = 3 * time.Second

// ErrUnexpectedStatus is returned when an HTTP response has a 4xx or 5xx status code.
var ErrUnexpectedStatus = errors.New("unexpected HTTP status")

// State represents the health check outcome for a URL.
type State string

const (
	StateUp      State = "UP"
	StateDown    State = "DOWN"
	StateTimeout State = "TIMEOUT"
)

// Result holds the outcome of checking a single URL.
type Result struct {
	URL      string
	Status   int
	Duration time.Duration
	Err      error
}

// State classifies the result as UP, DOWN, or TIMEOUT using errors.Is.
func (r Result) State() State {
	if r.Err == nil {
		return StateUp
	}
	if errors.Is(r.Err, context.DeadlineExceeded) {
		return StateTimeout
	}
	return StateDown
}

// ReadURLs reads non-empty, non-comment lines from path.
func ReadURLs(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()

	return parseURLs(f)
}

func parseURLs(r io.Reader) ([]string, error) {
	var urls []string
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		urls = append(urls, line)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("scan urls: %w", err)
	}
	return urls, nil
}

// CheckURL performs a single HTTP GET against rawURL with a bounded context timeout.
func CheckURL(ctx context.Context, client *http.Client, rawURL string, timeout time.Duration) Result {
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	if client == nil {
		client = http.DefaultClient
	}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	start := time.Now()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, rawURL, nil)
	if err != nil {
		return Result{
			URL:      rawURL,
			Duration: time.Since(start),
			Err:      fmt.Errorf("check %s: %w", rawURL, err),
		}
	}

	resp, err := client.Do(req)
	duration := time.Since(start)
	if err != nil {
		return Result{
			URL:      rawURL,
			Duration: duration,
			Err:      fmt.Errorf("check %s: %w", rawURL, err),
		}
	}
	// Drain and close the body so underlying connections can be reused.
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	if resp.StatusCode >= http.StatusBadRequest {
		return Result{
			URL:      rawURL,
			Status:   resp.StatusCode,
			Duration: duration,
			Err:      fmt.Errorf("check %s: %w (%d)", rawURL, ErrUnexpectedStatus, resp.StatusCode),
		}
	}

	return Result{
		URL:      rawURL,
		Status:   resp.StatusCode,
		Duration: duration,
	}
}

// CheckAll checks all urls concurrently using a worker pool of at most workers goroutines.
// The returned channel streams results as workers finish and is closed when all work completes.
func CheckAll(ctx context.Context, client *http.Client, urls []string, workers int, timeout time.Duration) <-chan Result {
	results := make(chan Result)
	if len(urls) == 0 {
		close(results)
		return results
	}

	if workers < 1 {
		workers = 1
	}
	if workers > len(urls) {
		workers = len(urls)
	}

	jobs := make(chan string)
	var wg sync.WaitGroup

	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for u := range jobs {
				if ctx.Err() != nil {
					return
				}
				res := CheckURL(ctx, client, u, timeout)
				select {
				case results <- res:
				case <-ctx.Done():
					return
				}
			}
		}()
	}

	go func() {
		defer close(jobs)
		for _, u := range urls {
			select {
			case jobs <- u:
			case <-ctx.Done():
				return
			}
		}
	}()

	go func() {
		wg.Wait()
		close(results)
	}()

	return results
}
