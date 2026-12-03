package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	chcdc "github.com/osmanok/go-pq-cdc-clickhouse"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	connector, err := chcdc.NewConnectorWithConfigFile(ctx, "config.yaml", nil)
	if err != nil {
		slog.Error("failed to create clickhouse cdc connector", "error", err)
		os.Exit(1)
	}
	defer func() { _ = connector.Close() }()

	if err := connector.Start(ctx); err != nil {
		slog.Error("connector exited with error", "error", err)
		os.Exit(1)
	}
}
