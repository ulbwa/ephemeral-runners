package scaler

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/actions/scaleset"
	"github.com/actions/scaleset/listener"
	"github.com/google/uuid"

	"github.com/ulbwa/ephemeral-runners/internal/docker"
	"github.com/ulbwa/ephemeral-runners/internal/options"
	"github.com/ulbwa/ephemeral-runners/internal/scheduler"
)

const reconnectDelay = 5 * time.Second

type targetClient struct {
	target options.Target
	client *scaleset.Client
	ids    map[string]int
}

// Service manages scale sets across one or more GitHub targets (orgs/repos),
// sharing a single host budget, FIFO queue, and background image puller.
type Service struct {
	opts    *options.Options
	targets []*targetClient
	runtime *docker.Runtime
	logger  *slog.Logger
}

// NewService initializes GitHub App clients for every target.
func NewService(opts *options.Options, runtime *docker.Runtime, logger *slog.Logger) (*Service, error) {
	parsedTargets, err := opts.ParseTargets()
	if err != nil {
		return nil, err
	}

	keyBytes, err := os.ReadFile(opts.GitHubPrivateKeyPath)
	if err != nil {
		return nil, fmt.Errorf("read private key %q: %w", opts.GitHubPrivateKeyPath, err)
	}

	sysInfo := scaleset.SystemInfo{
		System:    "ephemeral-runners",
		Subsystem: "scaler",
		Version:   "0.2.0",
	}

	targets := make([]*targetClient, 0, len(parsedTargets))
	for _, t := range parsedTargets {
		cli, err := scaleset.NewClientWithGitHubApp(
			scaleset.ClientWithGitHubAppConfig{
				GitHubConfigURL: t.URL,
				GitHubAppAuth: scaleset.GitHubAppAuth{
					ClientID:       opts.GitHubAppID,
					InstallationID: t.InstallationID,
					PrivateKey:     string(keyBytes),
				},
				SystemInfo: sysInfo,
			},
		)
		if err != nil {
			return nil, fmt.Errorf("create scaleset client for %q: %w", t.URL, err)
		}
		targets = append(targets, &targetClient{
			target: t,
			client: cli,
			ids:    make(map[string]int),
		})
	}

	return &Service{
		opts:    opts,
		targets: targets,
		runtime: runtime,
		logger:  logger,
	}, nil
}

// Run detects host resources, reconciles scale sets across all targets, runs
// background image pulling, listens for jobs, and drains cleanly on shutdown.
func (s *Service) Run(ctx context.Context) error {
	hostCPUs, hostMemMiB, err := s.runtime.HostResources(ctx)
	if err != nil {
		return err
	}

	capacityCPUs := hostCPUs
	if s.opts.CapacityCPUs > 0 {
		capacityCPUs = s.opts.CapacityCPUs
	}
	capacityMiB := hostMemMiB
	if s.opts.CapacityMiB > 0 {
		capacityMiB = s.opts.CapacityMiB
	}

	effectiveCPUs := int(float64(capacityCPUs) / s.opts.CPUAllocRatio)
	if effectiveCPUs < capacityCPUs {
		effectiveCPUs = capacityCPUs
	}
	overcommit := s.opts.CPUAllocRatio < 1.0

	s.logger.Info(
		"host capacity resolved",
		slog.Int("capacityCPUs", capacityCPUs),
		slog.Int("effectiveCPUs", effectiveCPUs),
		slog.Float64("cpuAllocRatio", s.opts.CPUAllocRatio),
		slog.Int64("capacityMiB", capacityMiB),
		slog.Int("detectedCPUs", hostCPUs),
		slog.Int64("detectedMemMiB", hostMemMiB),
		slog.Int64("memoryPerCoreMiB", s.opts.MemoryPerCoreMiB),
		slog.Float64("swapRatio", s.opts.SwapRatio),
	)

	specs, effectiveDefaultCores, clamped := s.opts.BuildScaleSets(capacityCPUs, capacityMiB)
	if len(specs) == 0 {
		return fmt.Errorf(
			"host capacity (%d cpu, %d mib) cannot fit any runner size with memory per core %d mib",
			capacityCPUs,
			capacityMiB,
			s.opts.MemoryPerCoreMiB,
		)
	}
	if clamped {
		s.logger.Warn(
			"DEFAULT_CORES does not fit host capacity, falling back to largest available size",
			slog.Int("requestedCores", s.opts.DefaultCores),
			slog.Int("effectiveCores", effectiveDefaultCores),
		)
	}

	clientsByTarget := make(map[string]*targetClient, len(s.targets))
	for _, tc := range s.targets {
		clientsByTarget[tc.target.URL] = tc
		rgID, err := resolveRunnerGroupID(ctx, tc.client, s.opts.GitHubRunnerGroup)
		if err != nil {
			return fmt.Errorf("target %q: %w", tc.target.URL, err)
		}
		for _, spec := range specs {
			id, err := ensureScaleSet(ctx, tc.client, rgID, spec)
			if err != nil {
				return fmt.Errorf("target %q: %w", tc.target.URL, err)
			}
			tc.ids[spec.Name] = id
			s.logger.Info(
				"scale set ready",
				slog.String("target", tc.target.URL),
				slog.String("name", spec.Name),
				slog.Int("id", id),
				slog.Int("cpus", spec.CPUs),
				slog.Int64("memMiB", spec.MemoryMiB),
			)
		}
	}

	runnerCtx := context.WithoutCancel(ctx)
	sched := scheduler.New(
		runnerCtx,
		effectiveCPUs,
		capacityMiB,
		overcommit,
		func(rCtx context.Context, req scheduler.LaunchRequest) error {
			tc := clientsByTarget[req.Job.Target]
			return s.launchRunner(rCtx, tc, req)
		},
		s.logger,
	)

	var wg sync.WaitGroup

	// Embedded background image puller (never blocks job scheduling).
	if s.opts.PullInterval > 0 {
		images := s.opts.UniqueImages(specs)
		wg.Go(func() {
			s.runPullLoop(ctx, images)
		})
	}

	// Embedded periodic cleanup of unused ghr-* cache volumes.
	if s.opts.CachePruneInterval > 0 {
		wg.Go(func() {
			s.runPruneLoop(ctx)
		})
	}

	// Start one listener per (target, scaleSet).
	for _, tc := range s.targets {
		for _, spec := range specs {
			job := scheduler.JobSpec{
				Key:       tc.target.URL + "/" + spec.Name,
				Target:    tc.target.URL,
				ScaleSet:  spec.Name,
				Image:     spec.Image,
				CPUs:      spec.CPUs,
				MemoryMiB: spec.MemoryMiB,
				SwapMiB:   spec.SwapMiB,
			}
			maxRunners := maxFit(effectiveCPUs, capacityMiB, spec.CPUs, spec.MemoryMiB)
			targetClientRef := tc
			scaleSetID := tc.ids[spec.Name]
			wg.Go(func() {
				s.runListenerLoop(
					ctx,
					targetClientRef,
					job,
					scaleSetID,
					maxRunners,
					sched,
				)
			})
		}
	}

	<-ctx.Done()
	wg.Wait()

	drainCtx, cancel := context.WithTimeout(context.Background(), time.Duration(s.opts.DrainSeconds)*time.Second)
	defer cancel()
	return sched.Drain(drainCtx)
}

func (s *Service) runPullLoop(ctx context.Context, images []string) {
	// Warm/refresh immediately in the background on startup, then every PullInterval.
	s.runtime.PullImages(ctx, images)
	ticker := time.NewTicker(s.opts.PullInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.runtime.PullImages(ctx, images)
		}
	}
}

func (s *Service) runPruneLoop(ctx context.Context) {
	ticker := time.NewTicker(s.opts.CachePruneInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.runtime.PruneCacheVolumes(ctx)
		}
	}
}

func (s *Service) runListenerLoop(
	ctx context.Context,
	tc *targetClient,
	job scheduler.JobSpec,
	scaleSetID int,
	maxRunners int,
	sched *scheduler.Scheduler,
) {
	log := s.logger.With(slog.String("target", tc.target.URL), slog.String("scaleSet", job.ScaleSet))

	for {
		if ctx.Err() != nil {
			return
		}

		msgClient, err := tc.client.MessageSessionClient(ctx, scaleSetID, hostname(job.ScaleSet))
		if err != nil {
			log.Warn("create message session failed, reconnecting", slog.String("error", err.Error()), slog.Duration("in", reconnectDelay))
			sleepCtx(ctx, reconnectDelay)
			continue
		}

		l, err := listener.New(msgClient, listener.Config{
			ScaleSetID: scaleSetID,
			MaxRunners: maxRunners,
			Logger:     log,
		})
		if err != nil {
			if closeErr := msgClient.Close(context.WithoutCancel(ctx)); closeErr != nil {
				log.Debug("close message session failed", slog.String("error", closeErr.Error()))
			}
			log.Error("create listener failed", slog.String("error", err.Error()))
			sleepCtx(ctx, reconnectDelay)
			continue
		}

		handler := &scaleHandler{
			job:           job,
			sessionClient: msgClient,
			scheduler:     sched,
			logger:        log,
		}

		err = l.Run(ctx, handler)
		if closeErr := msgClient.Close(context.WithoutCancel(ctx)); closeErr != nil && ctx.Err() == nil {
			log.Debug("close message session failed", slog.String("error", closeErr.Error()))
		}
		if ctx.Err() != nil {
			return
		}
		log.Warn("listener failed, reconnecting", slog.String("error", err.Error()), slog.Duration("in", reconnectDelay))
		sleepCtx(ctx, reconnectDelay)
	}
}

func (s *Service) launchRunner(ctx context.Context, tc *targetClient, req scheduler.LaunchRequest) error {
	scaleSetID := tc.ids[req.Job.ScaleSet]
	runnerName := fmt.Sprintf("%s-%s", req.Job.ScaleSet, uuid.NewString()[:8])

	jit, err := tc.client.GenerateJitRunnerConfig(ctx, &scaleset.RunnerScaleSetJitRunnerSetting{
		Name: runnerName,
	}, scaleSetID)
	if err != nil {
		return fmt.Errorf("generate JIT config: %w", err)
	}

	handle, err := s.runtime.StartRunner(ctx, docker.RunRequest{
		RunnerName:    runnerName,
		ScaleSet:      req.Job.ScaleSet,
		Image:         req.Job.Image,
		DindImage:     s.opts.DindImage,
		DockerCLIPath: s.opts.DockerCLIPath,
		JITConfig:     jit.EncodedJITConfig,
		Slot:          req.Alloc.Slot,
		CPUs:          req.Job.CPUs,
		CPUSet:        req.Alloc.CPUSet,
		MemoryMiB:     req.Alloc.MemMiB,
		SwapMiB:       req.Alloc.Swap,
	})
	if err != nil {
		return err
	}
	defer func() {
		if rmErr := s.runtime.RemoveRunner(context.WithoutCancel(ctx), handle); rmErr != nil {
			s.logger.Warn("failed to remove runner container", slog.String("runner", runnerName), slog.String("error", rmErr.Error()))
		} else {
			s.logger.Info("runner removed", slog.String("runner", runnerName), slog.String("slot", req.Alloc.Slot))
		}
	}()

	code, err := s.runtime.WaitRunner(ctx, handle)
	if err != nil {
		return fmt.Errorf("wait runner %q: %w", runnerName, err)
	}
	if code != 0 {
		s.logger.Warn("runner exited with non-zero status", slog.String("runner", runnerName), slog.Int64("exitCode", code))
	}
	return nil
}

type scaleHandler struct {
	job           scheduler.JobSpec
	sessionClient listener.Client
	scheduler     *scheduler.Scheduler
	logger        *slog.Logger
}

func (h *scaleHandler) Scale(ctx context.Context, msg *scaleset.RunnerScaleSetMessage) error {
	if msg == nil {
		return nil
	}

	if len(msg.JobAvailableMessages) > 0 {
		requestIDs := make([]int64, 0, len(msg.JobAvailableMessages))
		for _, job := range msg.JobAvailableMessages {
			requestIDs = append(requestIDs, job.RunnerRequestID)
		}
		if _, err := h.sessionClient.AcquireJobs(ctx, requestIDs); err != nil {
			return fmt.Errorf("acquire jobs: %w", err)
		}
	}

	for _, jobInfo := range msg.JobStartedMessages {
		h.logger.Info("job started",
			slog.String("runner", jobInfo.RunnerName),
			slog.String("repo", jobInfo.RepositoryName),
			slog.String("job", jobInfo.JobDisplayName),
		)
	}

	for _, jobInfo := range msg.JobCompletedMessages {
		h.logger.Info("job completed",
			slog.String("runner", jobInfo.RunnerName),
			slog.String("repo", jobInfo.RepositoryName),
			slog.String("job", jobInfo.JobDisplayName),
			slog.String("result", jobInfo.Result),
		)
	}

	if msg.Statistics != nil {
		h.scheduler.Ensure(h.job, msg.Statistics.TotalAssignedJobs)
	}
	return nil
}

func resolveRunnerGroupID(ctx context.Context, cli *scaleset.Client, groupName string) (int, error) {
	if groupName == scaleset.DefaultRunnerGroup {
		return 1, nil
	}
	rg, err := cli.GetRunnerGroupByName(ctx, groupName)
	if err != nil {
		return 0, fmt.Errorf("get runner group %q: %w", groupName, err)
	}
	return rg.ID, nil
}

func ensureScaleSet(ctx context.Context, cli *scaleset.Client, runnerGroupID int, spec options.ScaleSetSpec) (int, error) {
	labels := make([]scaleset.Label, len(spec.Labels))
	for i, n := range spec.Labels {
		labels[i] = scaleset.Label{Name: n}
	}
	existing, err := cli.GetRunnerScaleSet(ctx, runnerGroupID, spec.Name)
	if err == nil && existing != nil {
		if _, err := cli.UpdateRunnerScaleSet(ctx, existing.ID, &scaleset.RunnerScaleSet{
			Name:          spec.Name,
			RunnerGroupID: runnerGroupID,
			Labels:        labels,
			RunnerSetting: scaleset.RunnerSetting{DisableUpdate: true},
		}); err != nil {
			return 0, fmt.Errorf("update scale set %q: %w", spec.Name, err)
		}
		return existing.ID, nil
	}
	created, err := cli.CreateRunnerScaleSet(ctx, &scaleset.RunnerScaleSet{
		Name:          spec.Name,
		RunnerGroupID: runnerGroupID,
		Labels:        labels,
		RunnerSetting: scaleset.RunnerSetting{DisableUpdate: true},
	})
	if err != nil {
		return 0, fmt.Errorf("create scale set %q: %w", spec.Name, err)
	}
	return created.ID, nil
}

func maxFit(capCPUs int, capMiB int64, cpus int, memMiB int64) int {
	byCPU := capCPUs / cpus
	byMem := int(capMiB / memMiB)
	if byCPU < byMem {
		return byCPU
	}
	return byMem
}

func hostname(scaleSetName string) string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "scaler"
	}
	return fmt.Sprintf("%s-%s", host, strings.TrimSpace(scaleSetName))
}

func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
