package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestCheckURL(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			w.WriteHeader(http.StatusOK)
		case "/fail":
			w.WriteHeader(http.StatusInternalServerError)
		case "/slow":
			select {
			case <-time.After(200 * time.Millisecond):
				w.WriteHeader(http.StatusOK)
			case <-r.Context().Done():
			}
		}
	}))
	defer srv.Close()

	tests := []struct {
		name       string
		url        string
		timeout    time.Duration
		wantState  State
		wantStatus int
		wantErrIs  error
	}{
		{
			name:       "healthy 200",
			url:        srv.URL + "/ok",
			timeout:    time.Second,
			wantState:  StateUp,
			wantStatus: http.StatusOK,
		},
		{
			name:       "server error 500",
			url:        srv.URL + "/fail",
			timeout:    time.Second,
			wantState:  StateDown,
			wantStatus: http.StatusInternalServerError,
			wantErrIs:  ErrUnexpectedStatus,
		},
		{
			name:      "request timeout",
			url:       srv.URL + "/slow",
			timeout:   30 * time.Millisecond,
			wantState: StateTimeout,
			wantErrIs: context.DeadlineExceeded,
		},
		{
			name:      "invalid url",
			url:       "://bad-url",
			timeout:   time.Second,
			wantState: StateDown,
		},
	}

	client := srv.Client()
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			res := CheckURL(context.Background(), client, tc.url, tc.timeout)

			if got := res.State(); got != tc.wantState {
				t.Fatalf("State() = %s, want %s (err=%v)", got, tc.wantState, res.Err)
			}
			if res.Status != tc.wantStatus {
				t.Errorf("Status = %d, want %d", res.Status, tc.wantStatus)
			}
			if tc.wantState == StateUp {
				if res.Err != nil {
					t.Errorf("unexpected error: %v", res.Err)
				}
				return
			}
			if res.Err == nil {
				t.Fatal("expected error, got nil")
			}
			if !strings.Contains(res.Err.Error(), tc.url) {
				t.Errorf("error %q does not wrap URL %q", res.Err.Error(), tc.url)
			}
			if tc.wantErrIs != nil && !errors.Is(res.Err, tc.wantErrIs) {
				t.Errorf("errors.Is(%v, %v) = false", res.Err, tc.wantErrIs)
			}
		})
	}
}

func TestCheckAll(t *testing.T) {
	tests := []struct {
		name    string
		numURLs int
		workers int
	}{
		{name: "empty", numURLs: 0, workers: 4},
		{name: "single worker", numURLs: 5, workers: 1},
		{name: "bounded pool", numURLs: 10, workers: 3},
		{name: "more workers than urls", numURLs: 3, workers: 8},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var active atomic.Int32
			var maxActive atomic.Int32

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				cur := active.Add(1)
				for {
					prev := maxActive.Load()
					if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
						break
					}
				}
				time.Sleep(10 * time.Millisecond)
				active.Add(-1)
				w.WriteHeader(http.StatusOK)
			}))
			defer srv.Close()

			urls := make([]string, tc.numURLs)
			for i := range urls {
				urls[i] = srv.URL
			}

			var got []Result
			for res := range CheckAll(context.Background(), srv.Client(), urls, tc.workers, time.Second) {
				got = append(got, res)
			}

			if len(got) != tc.numURLs {
				t.Fatalf("got %d results, want %d", len(got), tc.numURLs)
			}
			if tc.numURLs > 0 && int(maxActive.Load()) > tc.workers {
				t.Errorf("max concurrent requests = %d, exceeded workers = %d", maxActive.Load(), tc.workers)
			}
		})
	}
}

func TestCheckAllCancel(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(time.Second):
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	urls := []string{srv.URL, srv.URL, srv.URL, srv.URL}

	results := CheckAll(ctx, srv.Client(), urls, 2, time.Second)
	cancel()

	for range results {
		// Drain channel to ensure workers exit cleanly without leaking or hanging.
	}
}

func TestParseURLs(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  []string
	}{
		{
			name:  "empty",
			input: "",
			want:  nil,
		},
		{
			name:  "comments and blank lines",
			input: "# header\n\n  https://go.dev  \n# skip\nhttps://pkg.go.dev\n",
			want:  []string{"https://go.dev", "https://pkg.go.dev"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseURLs(strings.NewReader(tc.input))
			if err != nil {
				t.Fatalf("parseURLs error: %v", err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Errorf("got[%d] = %q, want %q", i, got[i], tc.want[i])
				}
			}
		})
	}
}

func BenchmarkCheckAll(b *testing.B) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	urls := make([]string, 20)
	for i := range urls {
		urls[i] = srv.URL
	}
	client := srv.Client()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		for range CheckAll(context.Background(), client, urls, 4, time.Second) {
		}
	}
}
