.PHONY: test race vet fmt bench examples

test:
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./...

fmt:
	gofmt -w .

bench:
	go test -bench=. -benchmem ./...

examples:
	go run ./examples/basic
	go run ./examples/retry
	go run ./examples/shutdown
