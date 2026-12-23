package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/alecthomas/kong"

	"github.com/ulbwa/ephemeral-runners/internal/docker"
	"github.com/ulbwa/ephemeral-runners/internal/options"
	"github.com/ulbwa/ephemeral-runners/internal/scaler"
)

func main() {
	var opts options.Options
	kong.Parse(
		&opts,
		kong.Name("scaler"),
		kong.Description("Self-hosted ephemeral GitHub Actions runner scaler (multi-org, single host)."),
	)

	if err := opts.Validate(); err != nil {
		slog.New(slog.NewTextHandler(os.Stderr, nil)).Error("invalid options", slog.String("error", err.Error()))
		os.Exit(1)
	}

	logger := newLogger(opts.LogLevel, opts.LogFormat)

	runtime, err := docker.NewRuntime(logger)
	if err != nil {
		logger.Error("failed to initialize docker runtime", slog.String("error", err.Error()))
		os.Exit(1)
	}
	defer func() {
		if closeErr := runtime.Close(); closeErr != nil {
			logger.Warn("failed to close docker runtime", slog.String("error", closeErr.Error()))
		}
	}()

	svc, err := scaler.NewService(&opts, runtime, logger)
	if err != nil {
		logger.Error("failed to initialize scaler service", slog.String("error", err.Error()))
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger.Info(
		"starting ephemeral runners scaler",
		slog.String("prefix", opts.Prefix),
		slog.Int("targets", len(opts.GitHubTargets)),
		slog.Duration("pullInterval", opts.PullInterval),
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
	handlerOpts := &slog.HandlerOptions{Level: lvl}
	if strings.ToLower(format) == "json" {
		return slog.New(slog.NewJSONHandler(os.Stdout, handlerOpts))
	}
	return slog.New(slog.NewTextHandler(os.Stdout, handlerOpts))
}
