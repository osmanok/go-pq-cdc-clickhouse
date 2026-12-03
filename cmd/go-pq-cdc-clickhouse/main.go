package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	clickhousecdc "github.com/osmanok/go-pq-cdc-clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse"
	"github.com/osmanok/go-pq-cdc-clickhouse/clickhouse/writer"
	"github.com/osmanok/go-pq-cdc-clickhouse/config"
)

var (
	version = "dev"
	commit  = "none"
	date    = "unknown"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "generate-ddl" {
		if err := runGenerateDDL(os.Args[2:]); err != nil {
			slog.Error("generate-ddl failed", "error", err)
			os.Exit(1)
		}
		return
	}

	var (
		configPath  string
		showVersion bool
	)

	flag.StringVar(&configPath, "config", os.Getenv("CDC_CONFIG_PATH"), "Path to YAML or JSON config file")
	flag.StringVar(&configPath, "c", os.Getenv("CDC_CONFIG_PATH"), "Path to YAML or JSON config file (shorthand)")
	flag.BoolVar(&showVersion, "version", false, "Print version information and exit")
	flag.Parse()

	if showVersion {
		fmt.Printf("go-pq-cdc-clickhouse %s (commit=%s, built=%s)\n", version, commit, date)
		return
	}

	if configPath == "" {
		slog.Error("missing config path; pass --config <path> or set CDC_CONFIG_PATH")
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	connector, err := clickhousecdc.NewConnectorWithConfigFile(ctx, configPath, nil)
	if err != nil {
		slog.Error("failed to initialize clickhouse cdc connector", "error", err)
		os.Exit(1)
	}
	defer func() {
		if cErr := connector.Close(); cErr != nil {
			slog.Error("connector close error", "error", cErr)
		}
	}()

	if err := connector.Start(ctx); err != nil {
		slog.Error("connector exited with error", "error", err)
		os.Exit(1)
	}
}

func runGenerateDDL(args []string) error {
	fs := flag.NewFlagSet("generate-ddl", flag.ExitOnError)
	var (
		configPath  string
		replicated  bool
		distributed bool
		shardingKey string
	)
	fs.StringVar(&configPath, "config", os.Getenv("CDC_CONFIG_PATH"), "Path to YAML or JSON config file")
	fs.StringVar(&configPath, "c", os.Getenv("CDC_CONFIG_PATH"), "Path to YAML or JSON config file (shorthand)")
	fs.BoolVar(&replicated, "replicated", false, "Emit ReplicatedReplacingMergeTree / ReplicatedMergeTree engines")
	fs.BoolVar(&distributed, "distributed", false, "Also emit Distributed table DDL (requires clickhouse.cluster)")
	fs.StringVar(&shardingKey, "sharding-key", "rand()", "Sharding expression for Distributed table")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if configPath == "" {
		return fmt.Errorf("missing config path; pass --config <path> or set CDC_CONFIG_PATH")
	}

	cfg, err := config.ReadConfigFile(configPath)
	if err != nil {
		return err
	}
	cfg.SetDefault()

	if distributed && strings.TrimSpace(cfg.ClickHouse.Cluster) == "" {
		return fmt.Errorf("--distributed requires clickhouse.cluster to be set in config")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	tables := collectSourceTables(cfg)
	if len(tables) == 0 {
		return fmt.Errorf("no source tables found in clickhouse.tableMapping, cdc.publication.tables, or cdc.snapshot.tables")
	}

	fmt.Printf("CREATE DATABASE IF NOT EXISTS `%s`", cfg.ClickHouse.Database)
	if cfg.ClickHouse.Cluster != "" {
		fmt.Printf(" ON CLUSTER `%s`", cfg.ClickHouse.Cluster)
	}
	fmt.Print(";\n\n")

	for _, tbl := range tables {
		pgInfo, err := clickhouse.IntrospectPGTable(ctx, cfg.CDC.DSN(), tbl.schema, tbl.name)
		if err != nil {
			return err
		}
		rule, _ := cfg.ClickHouse.ResolveTableRule(tbl.schema, tbl.name)
		ddl := clickhouse.GenerateCreateTableDDL(clickhouse.CreateTableOptions{
			Database:        rule.Database,
			Table:           rule.Table,
			Cluster:         cfg.ClickHouse.Cluster,
			SyncMode:        rule.SyncMode,
			Replicated:      replicated,
			MetadataColumns: cfg.ClickHouse.MetadataColumns,
			Rule:            rule,
			Source:          pgInfo,
		})
		fmt.Println(ddl)
		fmt.Println()

		if distributed {
			distDDL := clickhouse.GenerateDistributedTableDDL(
				rule.Database,
				rule.Table,
				rule.Table+"_distributed",
				cfg.ClickHouse.Cluster,
				shardingKey,
			)
			fmt.Println(distDDL)
			fmt.Println()
		}
	}

	if cfg.ClickHouse.DLQ.Enabled {
		db := cfg.ClickHouse.DLQ.Database
		if db == "" {
			db = cfg.ClickHouse.Database
		}
		fmt.Println(writer.DLQTableDDL(db, cfg.ClickHouse.DLQ.Table, cfg.ClickHouse.Cluster, cfg.ClickHouse.DLQ.RetentionDays) + ";")
	}
	return nil
}

type sourceTableRef struct {
	schema string
	name   string
}

func collectSourceTables(cfg config.Config) []sourceTableRef {
	if len(cfg.ClickHouse.TableMapping) > 0 {
		keys := make([]string, 0, len(cfg.ClickHouse.TableMapping))
		for k := range cfg.ClickHouse.TableMapping {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := make([]sourceTableRef, 0, len(keys))
		for _, k := range keys {
			s, t, ok := strings.Cut(k, ".")
			if !ok {
				s, t = "public", k
			}
			if s == "" {
				s = "public"
			}
			out = append(out, sourceTableRef{schema: s, name: t})
		}
		return out
	}

	srcTables := cfg.CDC.Publication.Tables
	if len(srcTables) == 0 {
		srcTables = cfg.CDC.Snapshot.Tables
	}
	out := make([]sourceTableRef, 0, len(srcTables))
	for _, t := range srcTables {
		s := t.Schema
		if s == "" {
			s = "public"
		}
		out = append(out, sourceTableRef{schema: s, name: t.Name})
	}
	return out
}
