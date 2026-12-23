# Contributing

Thanks for considering a contribution to Go Concurrency Guard.

## Development

Requirements:

- Go 1.24 or newer

Useful commands:

```bash
gofmt -w .
go vet ./...
go test ./...
go test -race ./...
go test -bench=. -benchmem ./...
```

The race detector needs a C compiler. On Windows, install one (for example MinGW-w64) or run it in Docker from PowerShell:

```powershell
docker run --rm -v "${PWD}:/src" -w /src golang:1.27 go test -race ./...
```

CI runs the tests, the race detector, and the linters on every pull request.

## Pull requests

- Keep changes focused.
- Run `gofmt`, `go vet`, `go test ./...`, and `go test -race ./...` before opening a PR.
- Prefer table-driven tests.
- Keep the public API race-safe. Shared counters belong in atomics; lifecycle state belongs behind the pool mutex.
- Do not add distributed workers, persistence, or a scheduler in the 0.1 line.

## Style

This project follows standard Go conventions:

- small interfaces
- explicit error returns
- `context.Context` as the first argument
- no panic for expected configuration or runtime errors
- jobs must observe cancellation; the pool cannot kill a goroutine that ignores `ctx`
