package scheduler

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ulbwa/ephemeral-runners/internal/config"
)

// Slot describes a reusable compute slot with a pinned CPU set.
type Slot struct {
	Name   string
	Class  string
	CPUSet string
	CPUs   int
	MemMiB int64
	Swap   int64
}

// LaunchRequest is passed to the RunnerLauncher when a slot is assigned.
type LaunchRequest struct {
	ScaleSet string
	Image    string
	Slot     Slot
	Waited   time.Duration
}

// Launcher creates, runs to completion, and removes a single ephemeral runner.
type Launcher func(ctx context.Context, req LaunchRequest) error

type queueItem struct {
	scaleSet   string
	class      string
	image      string
	enqueuedAt time.Time
}

// Scheduler coordinates a shared FIFO queue across all scale sets, enforcing
// total memory capacity, per-class slot limits, and CPU pinning.
type Scheduler struct {
	mu          sync.Mutex
	capacityMiB int64
	usedMiB     int64
	classes     map[string]config.Class
	freeSlots   map[string][]Slot
	queue       []queueItem
	running     map[string]int // scaleSet -> count
	active      int
	draining    bool
	launcher    Launcher
	logger      *slog.Logger
	wg          sync.WaitGroup
	baseCtx     context.Context
}

// New constructs a Scheduler with precomputed CPU-pinned slots per class.
func New(ctx context.Context, cfg *config.Config, launcher Launcher, logger *slog.Logger) *Scheduler {
	freeSlots := make(map[string][]Slot, len(cfg.Classes))
	for name, cls := range cfg.Classes {
		slots := make([]Slot, 0, cls.Slots)
		for i := 0; i < cls.Slots; i++ {
			slots = append(slots, Slot{
				Name:   fmt.Sprintf("%s-%d", name, i+1),
				Class:  name,
				CPUSet: cpuSetRange(i*cls.CPUs, cls.CPUs),
				CPUs:   cls.CPUs,
				MemMiB: cls.MemoryMiB,
				Swap:   cls.SwapMiB,
			})
		}
		freeSlots[name] = slots
	}
	return &Scheduler{
		capacityMiB: cfg.CapacityMiB,
		classes:     cfg.Classes,
		freeSlots:   freeSlots,
		running:     make(map[string]int),
		launcher:    launcher,
		logger:      logger,
		baseCtx:     ctx,
	}
}

// Ensure reconciles the desired total runner count (running + queued) for a scale set.
func (s *Scheduler) Ensure(ss config.ScaleSetConfig, desired int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.draining {
		return
	}
	if desired < 0 {
		desired = 0
	}

	running := s.running[ss.Name]
	queued := 0
	for _, item := range s.queue {
		if item.scaleSet == ss.Name {
			queued++
		}
	}

	targetQueued := desired - running
	if targetQueued < 0 {
		targetQueued = 0
	}

	switch {
	case targetQueued > queued:
		add := targetQueued - queued
		now := time.Now()
		for range add {
			s.queue = append(s.queue, queueItem{
				scaleSet:   ss.Name,
				class:      ss.Class,
				image:      ss.Image,
				enqueuedAt: now,
			})
		}
	case targetQueued < queued:
		// Cancel excess queued (not yet started) items from the back.
		toRemove := queued - targetQueued
		for i := len(s.queue) - 1; i >= 0 && toRemove > 0; i-- {
			if s.queue[i].scaleSet == ss.Name {
				s.queue = append(s.queue[:i], s.queue[i+1:]...)
				toRemove--
			}
		}
	}

	s.dispatchLocked()
}

// Drain stops accepting new jobs, clears the pending queue, and waits for active
// runners to finish or for ctx to expire.
func (s *Scheduler) Drain(ctx context.Context) error {
	s.mu.Lock()
	s.draining = true
	dropped := len(s.queue)
	s.queue = nil
	active := s.active
	s.mu.Unlock()

	s.logger.Info("draining scheduler", slog.Int("active", active), slog.Int("droppedQueue", dropped))

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		s.logger.Info("drain completed cleanly")
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		remaining := s.active
		s.mu.Unlock()
		return fmt.Errorf("drain timed out with %d active runner(s): %w", remaining, ctx.Err())
	}
}

func (s *Scheduler) dispatchLocked() {
	if s.draining || len(s.queue) == 0 {
		return
	}

	// Strict FIFO: only dispatch head-of-line items that fit, without starving
	// larger jobs (e.g. 4core) behind a continuous stream of smaller jobs.
	for len(s.queue) > 0 {
		head := s.queue[0]
		cls := s.classes[head.class]
		slots := s.freeSlots[head.class]
		if len(slots) == 0 || s.usedMiB+cls.MemoryMiB > s.capacityMiB {
			break
		}

		slot := slots[0]
		s.freeSlots[head.class] = slots[1:]
		s.queue = s.queue[1:]
		s.usedMiB += cls.MemoryMiB
		s.running[head.scaleSet]++
		s.active++

		waited := time.Since(head.enqueuedAt).Round(time.Second)
		queueLen := len(s.queue)
		usedMiB := s.usedMiB

		s.logger.Info(
			"runner scheduled",
			slog.String("scaleSet", head.scaleSet),
			slog.String("slot", slot.Name),
			slog.String("cpus", slot.CPUSet),
			slog.Duration("waited", waited),
			slog.Int64("usedMiB", usedMiB),
			slog.Int("queue", queueLen),
		)

		s.wg.Add(1)
		go func(item queueItem, slot Slot, waited time.Duration) {
			defer s.wg.Done()
			defer s.release(item, slot)

			err := s.launcher(s.baseCtx, LaunchRequest{
				ScaleSet: item.scaleSet,
				Image:    item.image,
				Slot:     slot,
				Waited:   waited,
			})
			if err != nil {
				s.logger.Error(
					"runner failed",
					slog.String("scaleSet", item.scaleSet),
					slog.String("slot", slot.Name),
					slog.String("error", err.Error()),
				)
			}
		}(head, slot, waited)
	}
}

func (s *Scheduler) release(item queueItem, slot Slot) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.freeSlots[slot.Class] = append(s.freeSlots[slot.Class], slot)
	s.usedMiB -= slot.MemMiB
	if s.usedMiB < 0 {
		s.usedMiB = 0
	}
	s.running[item.scaleSet]--
	if s.running[item.scaleSet] <= 0 {
		delete(s.running, item.scaleSet)
	}
	s.active--

	s.logger.Info(
		"runner slot released",
		slog.String("scaleSet", item.scaleSet),
		slog.String("slot", slot.Name),
		slog.Int64("usedMiB", s.usedMiB),
	)

	s.dispatchLocked()
}

func cpuSetRange(start, count int) string {
	parts := make([]string, count)
	for i := range count {
		parts[i] = strconv.Itoa(start + i)
	}
	return strings.Join(parts, ",")
}
