package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/ulbwa/ephemeral-runners/internal/config"
	"github.com/ulbwa/ephemeral-runners/internal/docker"
	"github.com/ulbwa/ephemeral-runners/internal/scaler"
)

func main() {
	configPath := flag.String("config", "/config/config.json", "Path to JSON config file")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}

	logger := newLogger(cfg.LogLevel, cfg.LogFormat)

	runtime, err := docker.NewRuntime(logger)
	if err != nil {
		logger.Error("failed to initialize docker runtime", slog.String("error", err.Error()))
		os.Exit(1)
	}
	defer func() { _ = runtime.Close() }()

	svc, err := scaler.NewService(cfg, runtime, logger)
	if err != nil {
		logger.Error("failed to initialize scaler service", slog.String("error", err.Error()))
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger.Info("starting ephemeral runners scaler",
		slog.String("url", cfg.GitHub.URL),
		slog.Int("scaleSets", len(cfg.ScaleSets)),
		slog.Int64("capacityMiB", cfg.CapacityMiB),
	)

	if err := svc.Run(ctx); err != nil {
		logger.Error("scaler exited with error", slog.String("error", err.Error()))
		os.Exit(1)
	}
}

func newLogger(level, format string) *slog.Logger {
	var lvl slog.Level
	switch strings.ToLower(level) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	opts := &slog.HandlerOptions{Level: lvl}
	if strings.ToLower(format) == "json" {
		return slog.New(slog.NewJSONHandler(os.Stdout, opts))
	}
	return slog.New(slog.NewTextHandler(os.Stdout, opts))
}
