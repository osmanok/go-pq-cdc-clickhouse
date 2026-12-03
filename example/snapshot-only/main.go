package main

import (
	"context"
	"log/slog"
	"os"

	chcdc "github.com/osmanok/go-pq-cdc-clickhouse"
)

func main() {
	ctx := context.Background()

	connector, err := chcdc.NewConnectorWithConfigFile(ctx, "config.yaml", nil)
	if err != nil {
		slog.Error("failed to create snapshot-only connector", "error", err)
		os.Exit(1)
	}
	defer func() { _ = connector.Close() }()

	if err := connector.Start(ctx); err != nil {
		slog.Error("snapshot export failed", "error", err)
		os.Exit(1)
	}
	slog.Info("snapshot-only export completed")
}
