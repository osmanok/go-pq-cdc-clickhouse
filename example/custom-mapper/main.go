package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	clickhousecdc "github.com/osmanok/go-pq-cdc-clickhouse"
	chcdc "github.com/osmanok/go-pq-cdc-clickhouse/cdc"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
)

func customMapper(msg *chcdc.Message) ([]clickhouse.Action, error) {
	if msg.Table != "orders" {
		return nil, nil
	}

	switch msg.Operation {
	case chcdc.OperationSnapshot, chcdc.OperationInsert, chcdc.OperationUpdate:
		if msg.NewData["is_test"] == true {
			return nil, nil
		}

		targetTable := "orders_eu"
		if msg.NewData["region"] == "us" {
			targetTable = "orders_us"
		}

		version := uint64(msg.LSN)
		if msg.Operation == chcdc.OperationSnapshot {
			version = 0
		}

		return []clickhouse.Action{{
			Type:      clickhouse.ActionInsert,
			Database:  "analytics",
			Table:     targetTable,
			Operation: string(msg.Operation),
			EventTime: msg.EventTime,
			Values: map[string]any{
				"order_id":    msg.NewData["id"],
				"customer_id": msg.NewData["customer_id"],
				"total_cents": msg.NewData["total_cents"],
				"status":      msg.NewData["status"],
				"created_at":  msg.NewData["created_at"],
			},
			Version: version,
		}}, nil

	case chcdc.OperationDelete:
		return []clickhouse.Action{{
			Type:      clickhouse.ActionInsert,
			Database:  "analytics",
			Table:     "orders_eu",
			Operation: string(msg.Operation),
			EventTime: msg.EventTime,
			Values: map[string]any{
				"order_id": msg.OldData["id"],
			},
			Version:  uint64(msg.LSN),
			IsDelete: true,
		}}, nil
	}

	return nil, nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	connector, err := clickhousecdc.NewConnectorWithConfigFile(ctx, "config.yaml", customMapper)
	if err != nil {
		slog.Error("failed to create custom mapper connector", "error", err)
		os.Exit(1)
	}
	defer func() { _ = connector.Close() }()

	if err := connector.Start(ctx); err != nil {
		slog.Error("connector exited with error", "error", err)
		os.Exit(1)
	}
}
