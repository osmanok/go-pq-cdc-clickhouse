.PHONY: test test-integration lint build build-cli bench tidy

# integration_test is a separate Go module so that the library's go.mod does
# not carry testcontainers and docker. Its targets run from that directory.

test:
	go test -race -count=1 ./...

test-integration:
	cd integration_test && go test -v -race -tags=integration -timeout=10m ./...

lint:
	golangci-lint run ./...
	cd integration_test && golangci-lint run --build-tags=integration ./...

build:
	go build ./...

build-cli:
	go build -o bin/go-pq-cdc-clickhouse ./cmd/go-pq-cdc-clickhouse

bench:
	go test -bench=. -benchmem ./clickhouse/...

tidy:
	go mod tidy
	cd integration_test && go mod tidy
