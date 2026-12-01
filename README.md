# urlcheck — Concurrent URL Health Checker

A concurrent command-line URL health checker built using **only the Go standard library** (`net/http`, `context`, `sync`, `flag`, `os/signal`, `errors`).

## Features

- **Bounded Worker Pool**: Checks URLs concurrently using `N` worker goroutines (`-workers`), coordinating work via `jobs`/`results` channels and `sync.WaitGroup`.
- **Per-Request Context Timeout**: Every HTTP check is bounded by a **3-second** `context.WithTimeout`.
- **Error Wrapping & Inspection**: Errors are wrapped with the target URL (`fmt.Errorf("check %s: %w", rawURL, err)`), and timeouts are detected via `errors.Is(err, context.DeadlineExceeded)`.
- **Graceful Shutdown**: Handles `Ctrl+C` (`os.Interrupt`) cleanly using `signal.NotifyContext` so in-flight requests and workers exit without goroutine leaks.
- **Tested & Benchmarked**: Includes table-driven unit tests (`httptest.NewServer`), race-detector verification (`-race`), and a benchmark (`BenchmarkCheckAll`).

## Project Layout

```text
urlcheck/
├── go.mod            # Go 1.22 module definition (stdlib only)
├── main.go           # CLI flags, signal handling, and formatted report
├── checker.go        # URL reader, CheckURL timeout logic, and worker pool
├── checker_test.go   # Table-driven tests and BenchmarkCheckAll
├── urls.txt          # Sample URL list (one URL per line)
├── README.md         # Documentation and design notes
└── Output/           # Proof-of-run screenshots
    ├── cli-run.png   # Screenshot of `go run . -file urls.txt -workers 4`
    └── test-race.png # Screenshot of `go test -race -v ./...`
```

## How to Run

From inside the `urlcheck/` directory:

```bash
go run . -file urls.txt -workers 4
```

### Flags

| Flag | Default | Description |
|---|---|---|
| `-file` | `urls.txt` | Path to a file containing URLs, one per line (blank lines and `#` comments are ignored). |
| `-workers` | `4` | Number of concurrent worker goroutines in the pool. |

## Why 4 Workers by Default?

URL health checking is **I/O-bound** (waiting on DNS resolution, TLS handshakes, and HTTP responses) rather than CPU-bound. A default pool of **4 workers** provides solid concurrent throughput across endpoints without exhausting local sockets/file descriptors or triggering remote rate limits, and `CheckAll` automatically caps the pool at `len(urls)` for smaller lists.

## Verification & Benchmarks

```bash
# Run table-driven tests with the race detector
go test -race -v ./...

# Run benchmark with memory allocation stats
go test -bench=BenchmarkCheckAll -benchmem -run=NONE

# Static analysis and formatting check
go vet ./...
gofmt -l .
```

## Output Screenshots

Proof of execution is stored in the [`Output/`](Output/) folder:

- **CLI Run** (`go run . -file urls.txt -workers 4`):  
  ![CLI Run Output](Output/cli-run.png)

- **Race-Detector Tests** (`go test -race -v ./...`):  
  ![Race Detector Test Output](Output/test-race.png)
