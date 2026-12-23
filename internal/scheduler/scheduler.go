package scheduler

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const requeueGraceWindow = 60 * time.Second

type droppedEntry struct {
	enqueuedAt time.Time
	droppedAt  time.Time
}

// JobSpec uniquely identifies a scale set across multiple GitHub targets and its resource demand.
type JobSpec struct {
	Key       string // unique key across targets, e.g. "<targetURL>/<scaleSetName>"
	Target    string
	ScaleSet  string
	Image     string
	CPUs      int
	MemoryMiB int64
	SwapMiB   int64
}

// Allocation holds the dynamically assigned CPU cores and cache slot name for a job.
type Allocation struct {
	Slot     string
	SlotID   int
	Cores    []int
	CPUSet   string
	MemMiB   int64
	Swap     int64
	CPUsUsed int
}

// LaunchRequest is passed to Launcher when resources are allocated for a job.
type LaunchRequest struct {
	Job    JobSpec
	Alloc  Allocation
	Waited time.Duration
}

// Launcher creates, runs to completion, and removes a single ephemeral runner.
type Launcher func(ctx context.Context, req LaunchRequest) error

type queueItem struct {
	job        JobSpec
	enqueuedAt time.Time
}

// Scheduler coordinates a shared strict-FIFO queue across all targets and scale
// sets, dynamically allocating CPU cores and memory from a single host budget.
type Scheduler struct {
	mu           sync.Mutex
	capacityCPUs int
	capacityMiB  int64
	overcommit   bool
	usedCPUs     int
	usedMiB      int64
	coreInUse    []bool
	slotsInUse        map[int]bool // used in overcommit mode to assign unique cache slots
	droppedTimestamps map[string][]droppedEntry
	queue             []queueItem
	running           map[string]int // JobSpec.Key -> count
	active            int
	draining          bool
	launcher          Launcher
	logger            *slog.Logger
	wg                sync.WaitGroup
	baseCtx           context.Context
	now               func() time.Time
}

// New constructs a Scheduler with the given host CPU and memory budget.
// When overcommit is true, CPU pinning is disabled so multiple runners can
// share physical cores via CFS CPUShares and NanoCPUs.
func New(
	ctx context.Context,
	capacityCPUs int,
	capacityMiB int64,
	overcommit bool,
	launcher Launcher,
	logger *slog.Logger,
) *Scheduler {
	return &Scheduler{
		capacityCPUs:      capacityCPUs,
		capacityMiB:       capacityMiB,
		overcommit:        overcommit,
		coreInUse:         make([]bool, capacityCPUs),
		slotsInUse:        make(map[int]bool),
		droppedTimestamps: make(map[string][]droppedEntry),
		running:           make(map[string]int),
		launcher:          launcher,
		logger:            logger,
		baseCtx:           ctx,
		now:               time.Now,
	}
}

// Ensure reconciles the desired total runner count (running + queued) for a scale set.
func (s *Scheduler) Ensure(job JobSpec, desired int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.draining {
		return
	}
	if desired < 0 {
		desired = 0
	}

	running := s.running[job.Key]
	queued := 0
	for _, item := range s.queue {
		if item.job.Key == job.Key {
			queued++
		}
	}

	targetQueued := desired - running
	if targetQueued < 0 {
		targetQueued = 0
	}

	now := s.now()
	s.pruneDroppedLocked(now)

	switch {
	case targetQueued > queued:
		add := targetQueued - queued
		restored := false
		for range add {
			enqueuedAt := now
			if prev, ok := s.popDroppedLocked(job.Key); ok {
				enqueuedAt = prev
				restored = true
			}
			s.queue = append(s.queue, queueItem{
				job:        job,
				enqueuedAt: enqueuedAt,
			})
		}
		if restored {
			slices.SortStableFunc(s.queue, func(a, b queueItem) int {
				return a.enqueuedAt.Compare(b.enqueuedAt)
			})
		}
	case targetQueued < queued:
		toRemove := queued - targetQueued
		for i := len(s.queue) - 1; i >= 0 && toRemove > 0; i-- {
			if s.queue[i].job.Key == job.Key {
				s.droppedTimestamps[job.Key] = append(s.droppedTimestamps[job.Key], droppedEntry{
					enqueuedAt: s.queue[i].enqueuedAt,
					droppedAt:  now,
				})
				s.queue = append(s.queue[:i], s.queue[i+1:]...)
				toRemove--
			}
		}
	}

	s.dispatchLocked()
}

func (s *Scheduler) pruneDroppedLocked(now time.Time) {
	cutoff := now.Add(-requeueGraceWindow)
	for key, entries := range s.droppedTimestamps {
		kept := entries[:0]
		for _, e := range entries {
			if e.droppedAt.After(cutoff) {
				kept = append(kept, e)
			}
		}
		if len(kept) == 0 {
			delete(s.droppedTimestamps, key)
			continue
		}
		s.droppedTimestamps[key] = kept
	}
}

func (s *Scheduler) popDroppedLocked(key string) (time.Time, bool) {
	entries := s.droppedTimestamps[key]
	if len(entries) == 0 {
		return time.Time{}, false
	}
	// Pick the earliest original enqueue timestamp to preserve FIFO fairness.
	bestIdx := 0
	for i := 1; i < len(entries); i++ {
		if entries[i].enqueuedAt.Before(entries[bestIdx].enqueuedAt) {
			bestIdx = i
		}
	}
	best := entries[bestIdx].enqueuedAt
	entries = append(entries[:bestIdx], entries[bestIdx+1:]...)
	if len(entries) == 0 {
		delete(s.droppedTimestamps, key)
	} else {
		s.droppedTimestamps[key] = entries
	}
	return best, true
}

// Drain stops accepting new jobs, drops pending queue entries, and waits for
// active runners to finish or for ctx to expire.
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

	// Strict FIFO: prevent larger jobs from starving behind smaller ones.
	for len(s.queue) > 0 {
		head := s.queue[0]
		if s.usedCPUs+head.job.CPUs > s.capacityCPUs || s.usedMiB+head.job.MemoryMiB > s.capacityMiB {
			break
		}

		var alloc Allocation
		if s.overcommit {
			slotID := s.allocSlotIDLocked()
			alloc = Allocation{
				Slot:     fmt.Sprintf("%dcore-s%d", head.job.CPUs, slotID),
				SlotID:   slotID,
				MemMiB:   head.job.MemoryMiB,
				Swap:     head.job.SwapMiB,
				CPUsUsed: head.job.CPUs,
			}
		} else {
			cores := s.allocCoresLocked(head.job.CPUs)
			if len(cores) != head.job.CPUs {
				break
			}
			alloc = Allocation{
				Slot:     fmt.Sprintf("%dcore-c%d", head.job.CPUs, cores[0]),
				Cores:    cores,
				CPUSet:   formatCores(cores),
				MemMiB:   head.job.MemoryMiB,
				Swap:     head.job.SwapMiB,
				CPUsUsed: head.job.CPUs,
			}
		}

		s.queue = s.queue[1:]
		s.usedCPUs += head.job.CPUs
		s.usedMiB += head.job.MemoryMiB
		s.running[head.job.Key]++
		s.active++

		waited := time.Since(head.enqueuedAt).Round(time.Second)
		s.logger.Info(
			"runner scheduled",
			slog.String("target", head.job.Target),
			slog.String("scaleSet", head.job.ScaleSet),
			slog.String("slot", alloc.Slot),
			slog.String("cpus", alloc.CPUSet),
			slog.Duration("waited", waited),
			slog.Int("usedCPUs", s.usedCPUs),
			slog.Int64("usedMiB", s.usedMiB),
			slog.Int("queue", len(s.queue)),
		)

		item := head
		s.wg.Go(func() {
			defer s.release(item.job, alloc)

			err := s.launcher(s.baseCtx, LaunchRequest{
				Job:    item.job,
				Alloc:  alloc,
				Waited: waited,
			})
			if err != nil {
				s.logger.Error(
					"runner failed",
					slog.String("target", item.job.Target),
					slog.String("scaleSet", item.job.ScaleSet),
					slog.String("slot", alloc.Slot),
					slog.String("error", err.Error()),
				)
			}
		})
	}
}

func (s *Scheduler) allocCoresLocked(count int) []int {
	cores := make([]int, 0, count)
	for i, busy := range s.coreInUse {
		if !busy {
			cores = append(cores, i)
			if len(cores) == count {
				for _, c := range cores {
					s.coreInUse[c] = true
				}
				return cores
			}
		}
	}
	return nil
}

func (s *Scheduler) allocSlotIDLocked() int {
	for id := 1; ; id++ {
		if !s.slotsInUse[id] {
			s.slotsInUse[id] = true
			return id
		}
	}
}

func (s *Scheduler) release(job JobSpec, alloc Allocation) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.overcommit {
		delete(s.slotsInUse, alloc.SlotID)
	} else {
		for _, c := range alloc.Cores {
			s.coreInUse[c] = false
		}
	}
	s.usedCPUs -= job.CPUs
	if s.usedCPUs < 0 {
		s.usedCPUs = 0
	}
	s.usedMiB -= job.MemoryMiB
	if s.usedMiB < 0 {
		s.usedMiB = 0
	}
	s.running[job.Key]--
	if s.running[job.Key] <= 0 {
		delete(s.running, job.Key)
	}
	s.active--

	s.logger.Info(
		"runner slot released",
		slog.String("target", job.Target),
		slog.String("scaleSet", job.ScaleSet),
		slog.String("slot", alloc.Slot),
		slog.Int("usedCPUs", s.usedCPUs),
		slog.Int64("usedMiB", s.usedMiB),
	)

	s.dispatchLocked()
}

func formatCores(cores []int) string {
	parts := make([]string, len(cores))
	for i, c := range cores {
		parts[i] = strconv.Itoa(c)
	}
	return strings.Join(parts, ",")
}
