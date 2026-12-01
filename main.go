package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"time"
)

func main() {
	filePath := flag.String("file", "urls.txt", "path to file containing URLs, one per line")
	workers := flag.Int("workers", 4, "number of concurrent worker goroutines")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	if err := run(ctx, *filePath, *workers, os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, filePath string, workers int, out io.Writer) error {
	urls, err := ReadURLs(filePath)
	if err != nil {
		return err
	}
	if len(urls) == 0 {
		return fmt.Errorf("no URLs found in %s", filePath)
	}
	if workers < 1 {
		return fmt.Errorf("workers must be >= 1, got %d", workers)
	}

	client := &http.Client{}
	start := time.Now()
	results := CheckAll(ctx, client, urls, workers, DefaultTimeout)

	var upCount, downCount, timeoutCount int
	for res := range results {
		switch res.State() {
		case StateUp:
			upCount++
			fmt.Fprintf(out, "%-8s %-30s %s\n", res.State(), res.URL, res.Duration.Round(time.Millisecond))
		case StateTimeout:
			timeoutCount++
			fmt.Fprintf(out, "%-8s %-30s %s\n", res.State(), res.URL, formatError(res.Err))
		case StateDown:
			downCount++
			fmt.Fprintf(out, "%-8s %-30s %s\n", res.State(), res.URL, formatError(res.Err))
		}
	}

	elapsed := time.Since(start)
	checked := upCount + downCount + timeoutCount
	fmt.Fprintf(out, "\nChecked %d URLs in %.2fs\n", checked, elapsed.Seconds())
	fmt.Fprintf(out, "%d up  |  %d down  |  %d timed out\n", upCount, downCount, timeoutCount)

	if errors.Is(ctx.Err(), context.Canceled) {
		return ctx.Err()
	}
	return nil
}

func formatError(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded.Error()
	}

	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return dnsErr.Err
	}

	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return opErr.Err.Error()
	}

	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return urlErr.Err.Error()
	}

	return err.Error()
}
