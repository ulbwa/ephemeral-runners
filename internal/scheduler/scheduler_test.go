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
	// 4 vCPU / 8 GiB host (strict pinning)
	sched := New(context.Background(), 4, 8192, false, func(_ context.Context, req LaunchRequest) error {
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

	sched.Ensure(j1, 1)
	<-firstStarted
	sched.Ensure(j2, 1)
	<-firstStarted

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

func TestCPUOvercommitAllowsTwoFourCoreRunners(t *testing.T) {
	var mu sync.Mutex
	var started []LaunchRequest
	block := make(chan struct{})
	ready := make(chan struct{}, 2)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	// 4 physical vCPU at CPU_ALLOC_RATIO=0.5 -> 8 virtual vCPU budget, 16 GiB RAM.
	sched := New(context.Background(), 8, 16384, true, func(_ context.Context, req LaunchRequest) error {
		mu.Lock()
		started = append(started, req)
		mu.Unlock()
		ready <- struct{}{}
		<-block
		return nil
	}, logger)

	j4 := JobSpec{Key: "org/4core", Target: "org", ScaleSet: "4core", CPUs: 4, MemoryMiB: 8192}
	sched.Ensure(j4, 2)
	<-ready
	<-ready

	mu.Lock()
	if len(started) != 2 {
		t.Fatalf("expected 2 concurrent 4core runners in overcommit mode, got %d", len(started))
	}
	if started[0].Alloc.CPUSet != "" || started[1].Alloc.CPUSet != "" {
		t.Fatalf("expected empty CPUSet in overcommit mode, got %q and %q", started[0].Alloc.CPUSet, started[1].Alloc.CPUSet)
	}
	if started[0].Alloc.Slot == started[1].Alloc.Slot {
		t.Fatalf("expected distinct cache slots, both got %q", started[0].Alloc.Slot)
	}
	mu.Unlock()

	close(block)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := sched.Drain(ctx); err != nil {
		t.Fatalf("drain failed: %v", err)
	}
}

func TestPreserveFIFOPositionOnRequeue(t *testing.T) {
	now := time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	var started []string
	block := make(chan struct{})
	firstStarted := make(chan struct{}, 4)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	sched := New(context.Background(), 4, 8192, false, func(_ context.Context, req LaunchRequest) error {
		mu.Lock()
		started = append(started, req.Job.ScaleSet)
		mu.Unlock()
		firstStarted <- struct{}{}
		<-block
		return nil
	}, logger)
	sched.now = func() time.Time { return now }

	j1 := JobSpec{Key: "org/1core", Target: "org", ScaleSet: "1core", CPUs: 1, MemoryMiB: 2048}
	j4 := JobSpec{Key: "org/4core", Target: "org", ScaleSet: "4core", CPUs: 4, MemoryMiB: 8192}

	// Fill host capacity (8192 MiB) so queued items stay in the queue while we verify ordering.
	j2 := JobSpec{Key: "org/2core", Target: "org", ScaleSet: "2core", CPUs: 2, MemoryMiB: 4096}
	sched.Ensure(j2, 2)
	<-firstStarted
	<-firstStarted

	// 4core enqueued first, then 1core behind it.
	now = now.Add(1 * time.Second)
	sched.Ensure(j4, 1)
	now = now.Add(2 * time.Second)
	sched.Ensure(j1, 1)

	// GitHub drops 4core (5m assignment timeout) and requeues it 10s later.
	now = now.Add(10 * time.Second)
	sched.Ensure(j4, 0)
	now = now.Add(10 * time.Second)
	sched.Ensure(j4, 1)

	sched.mu.Lock()
	if len(sched.queue) != 2 || sched.queue[0].job.ScaleSet != "4core" || sched.queue[1].job.ScaleSet != "1core" {
		t.Fatalf("expected [4core, 1core] in FIFO queue after requeue, got %+v", sched.queue)
	}
	if len(sched.droppedTimestamps) != 0 {
		t.Fatalf("expected droppedTimestamps to be empty after restore, got %d", len(sched.droppedTimestamps))
	}
	sched.mu.Unlock()

	close(block)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := sched.Drain(ctx); err != nil {
		t.Fatalf("drain failed: %v", err)
	}
}
