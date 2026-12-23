package scheduler

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/ulbwa/ephemeral-runners/internal/config"
)

func TestStrictFIFOAndCapacity(t *testing.T) {
	cfg := &config.Config{
		CapacityMiB: 8192,
		Classes: map[string]config.Class{
			"2core": {CPUs: 2, MemoryMiB: 4096, Slots: 2},
			"4core": {CPUs: 4, MemoryMiB: 8192, Slots: 1},
		},
	}

	var mu sync.Mutex
	var started []string
	block := make(chan struct{})
	firstStarted := make(chan struct{}, 1)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	sched := New(context.Background(), cfg, func(_ context.Context, req LaunchRequest) error {
		mu.Lock()
		started = append(started, req.ScaleSet)
		n := len(started)
		mu.Unlock()
		if n == 1 {
			firstStarted <- struct{}{}
		}
		<-block
		return nil
	}, logger)

	ss2 := config.ScaleSetConfig{Name: "s2", Class: "2core", Image: "img"}
	ss4 := config.ScaleSetConfig{Name: "s4", Class: "4core", Image: "img"}

	// Start one 2core job (uses 4096 MiB), then enqueue a 4core job (needs 8192),
	// then another 2core job. Strict FIFO must NOT jump the second 2core ahead of 4core.
	sched.Ensure(ss2, 1)
	<-firstStarted

	sched.Ensure(ss4, 1)
	sched.Ensure(ss2, 2)
	time.Sleep(50 * time.Millisecond)

	mu.Lock()
	if len(started) != 1 || started[0] != "s2" {
		t.Fatalf("expected only first s2 to start while s4 waits at head of queue, got %v", started)
	}
	mu.Unlock()

	close(block)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := sched.Drain(ctx); err != nil {
		t.Fatalf("drain failed: %v", err)
	}
}
