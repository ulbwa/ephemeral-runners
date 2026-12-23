package scheduler

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"
)

func TestDynamicBudgetAndStrictFIFO(t *testing.T) {
	var mu sync.Mutex
	var started []LaunchRequest
	block := make(chan struct{})
	firstStarted := make(chan struct{}, 2)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	// 4 vCPU / 8 GiB host
	sched := New(context.Background(), 4, 8192, func(_ context.Context, req LaunchRequest) error {
		mu.Lock()
		started = append(started, req)
		mu.Unlock()
		firstStarted <- struct{}{}
		<-block
		return nil
	}, logger)

	j1 := JobSpec{Key: "org/1core", Target: "org", ScaleSet: "1core", CPUs: 1, MemoryMiB: 2048}
	j2 := JobSpec{Key: "user/2core", Target: "user", ScaleSet: "2core", CPUs: 2, MemoryMiB: 4096}
	j4 := JobSpec{Key: "org/4core", Target: "org", ScaleSet: "4core", CPUs: 4, MemoryMiB: 8192}

	// 1core + 2core should run concurrently across org and user (3 CPU / 6 GiB used).
	sched.Ensure(j1, 1)
	<-firstStarted
	sched.Ensure(j2, 1)
	<-firstStarted

	// 4core waits at the head of FIFO; a new 1core MUST wait behind it.
	sched.Ensure(j4, 1)
	sched.Ensure(j1, 2)
	time.Sleep(50 * time.Millisecond)

	mu.Lock()
	if len(started) != 2 {
		t.Fatalf("expected 2 concurrent runners (1core + 2core), got %d", len(started))
	}
	if started[0].Alloc.CPUSet != "0" || started[1].Alloc.CPUSet != "1,2" {
		t.Fatalf("unexpected CPU allocations: %q, %q", started[0].Alloc.CPUSet, started[1].Alloc.CPUSet)
	}
	mu.Unlock()

	close(block)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := sched.Drain(ctx); err != nil {
		t.Fatalf("drain failed: %v", err)
	}
}
