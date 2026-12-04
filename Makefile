.PHONY: test test-integration lint build build-cli bench tidy

# integration_test is a separate Go module so that the library's go.mod does
# not carry testcontainers and docker. Its targets run from that directory.

# spill/sqs is a separate module (it carries the AWS SDK).
test:
	go test -race -count=1 ./...
	cd spill/sqs && go test -race -count=1 ./...

test-integration:
	cd integration_test && go test -v -race -tags=integration -timeout=10m ./...

# Same version as .github/workflows/ci.yml; override to use a local binary.
GOLANGCI_LINT ?= go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0

lint:
	$(GOLANGCI_LINT) run ./...
	cd spill/sqs && $(GOLANGCI_LINT) run ./...
	cd integration_test && $(GOLANGCI_LINT) run --build-tags=integration ./...

build:
	go build ./...

build-cli:
	go build -o bin/go-pq-cdc-clickhouse ./cmd/go-pq-cdc-clickhouse

bench:
	go test -bench=. -benchmem ./clickhouse/...

tidy:
	go mod tidy
	cd spill/sqs && go mod tidy
	cd integration_test && go mod tidy
