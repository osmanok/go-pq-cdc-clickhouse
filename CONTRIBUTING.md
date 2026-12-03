# Contributing

Thanks for taking the time to contribute.

## Before you start

For anything larger than a small fix, open an issue first so the approach can be agreed before you write the code.

## Development

Requirements: Go 1.25+, and Docker for the integration suite.

```bash
make test               # unit tests with the race detector
make lint               # golangci-lint for both modules
make test-integration   # PostgreSQL + ClickHouse via Testcontainers
```

The integration suite lives in its own Go module (`integration_test/`), which points at the parent directory with a `replace` directive.

## Pull requests

- Every change in behaviour comes with a test. For a bug fix, add a test that fails without the fix first.
- Delivery guarantees are the core of this connector: a PostgreSQL position must never be acknowledged before the rows at or below it are written to ClickHouse. Call out any change that touches `cdc/ack_tracker.go`, `clickhouse/batch` or `connector.go`.
- Keep `make test`, `make lint` and `make test-integration` green.
- Use [Conventional Commits](https://www.conventionalcommits.org/) for commit messages (`fix:`, `feat:`, `docs:` …).

## Security

Do not report vulnerabilities in public issues; see [SECURITY.md](SECURITY.md).
