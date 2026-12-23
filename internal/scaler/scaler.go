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

	"github.com/ulbwa/ephemeral-runners/internal/config"
	"github.com/ulbwa/ephemeral-runners/internal/docker"
	"github.com/ulbwa/ephemeral-runners/internal/scheduler"
)

const reconnectDelay = 5 * time.Second

// Service manages all configured GitHub Actions Runner Scale Sets and routes
// scaling events into a shared FIFO scheduler.
type Service struct {
	cfg            *config.Config
	scalesetClient *scaleset.Client
	runtime        *docker.Runtime
	logger         *slog.Logger
}

// NewService initializes the GitHub Scale Set API client and Docker runtime.
func NewService(cfg *config.Config, runtime *docker.Runtime, logger *slog.Logger) (*Service, error) {
	keyBytes, err := os.ReadFile(cfg.GitHub.PrivateKeyPath)
	if err != nil {
		return nil, fmt.Errorf("read private key %q: %w", cfg.GitHub.PrivateKeyPath, err)
	}

	sysInfo := scaleset.SystemInfo{
		System:    "ephemeral-runners",
		Subsystem: "scaler",
		Version:   "0.1.0",
	}

	ssClient, err := scaleset.NewClientWithGitHubApp(
		scaleset.ClientWithGitHubAppConfig{
			GitHubConfigURL: cfg.GitHub.URL,
			GitHubAppAuth: scaleset.GitHubAppAuth{
				ClientID:       cfg.GitHub.AppID,
				InstallationID: cfg.GitHub.InstallationID,
				PrivateKey:     string(keyBytes),
			},
			SystemInfo: sysInfo,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("create scaleset client: %w", err)
	}

	return &Service{
		cfg:            cfg,
		scalesetClient: ssClient,
		runtime:        runtime,
		logger:         logger,
	}, nil
}

// Run reconciles scale sets, starts one listener per scale set, and drains
// active runners cleanly when ctx is cancelled.
func (s *Service) Run(ctx context.Context) error {
	runnerGroupID, err := s.resolveRunnerGroupID(ctx)
	if err != nil {
		return err
	}

	s.cleanupRemovedScaleSets(ctx, runnerGroupID)

	scaleSetIDs := make(map[string]int, len(s.cfg.ScaleSets))
	for _, ssCfg := range s.cfg.ScaleSets {
		id, err := s.ensureScaleSet(ctx, runnerGroupID, ssCfg)
		if err != nil {
			return err
		}
		scaleSetIDs[ssCfg.Name] = id
		s.logger.Info("scale set ready", slog.String("name", ssCfg.Name), slog.Int("id", id), slog.String("class", ssCfg.Class))
	}

	runnerCtx := context.WithoutCancel(ctx)
	sched := scheduler.New(runnerCtx, s.cfg, func(rCtx context.Context, req scheduler.LaunchRequest) error {
		return s.launchRunner(rCtx, scaleSetIDs[req.ScaleSet], req)
	}, s.logger)

	var wg sync.WaitGroup
	for _, ssCfg := range s.cfg.ScaleSets {
		wg.Add(1)
		go func(cfg config.ScaleSetConfig, id int) {
			defer wg.Done()
			s.runListenerLoop(ctx, cfg, id, sched)
		}(ssCfg, scaleSetIDs[ssCfg.Name])
	}

	<-ctx.Done()
	wg.Wait()

	drainCtx, cancel := context.WithTimeout(context.Background(), time.Duration(s.cfg.DrainSeconds)*time.Second)
	defer cancel()
	return sched.Drain(drainCtx)
}

func (s *Service) resolveRunnerGroupID(ctx context.Context) (int, error) {
	if s.cfg.GitHub.RunnerGroup == scaleset.DefaultRunnerGroup {
		return 1, nil
	}
	rg, err := s.scalesetClient.GetRunnerGroupByName(ctx, s.cfg.GitHub.RunnerGroup)
	if err != nil {
		return 0, fmt.Errorf("get runner group %q: %w", s.cfg.GitHub.RunnerGroup, err)
	}
	return rg.ID, nil
}

func (s *Service) cleanupRemovedScaleSets(ctx context.Context, runnerGroupID int) {
	for _, name := range s.cfg.RemoveScaleSets {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		existing, err := s.scalesetClient.GetRunnerScaleSet(ctx, runnerGroupID, name)
		if err != nil || existing == nil {
			continue
		}
		if err := s.scalesetClient.DeleteRunnerScaleSet(ctx, existing.ID); err != nil {
			s.logger.Warn("failed to delete removed scale set", slog.String("name", name), slog.String("error", err.Error()))
			continue
		}
		s.logger.Info("deleted removed scale set", slog.String("name", name), slog.Int("id", existing.ID))
	}
}

func (s *Service) ensureScaleSet(ctx context.Context, runnerGroupID int, ssCfg config.ScaleSetConfig) (int, error) {
	labels := buildLabels(ssCfg.EffectiveLabels())
	existing, err := s.scalesetClient.GetRunnerScaleSet(ctx, runnerGroupID, ssCfg.Name)
	if err == nil && existing != nil {
		if _, err := s.scalesetClient.UpdateRunnerScaleSet(ctx, existing.ID, &scaleset.RunnerScaleSet{
			Name:          ssCfg.Name,
			RunnerGroupID: runnerGroupID,
			Labels:        labels,
			RunnerSetting: scaleset.RunnerSetting{DisableUpdate: true},
		}); err != nil {
			return 0, fmt.Errorf("update scale set %q: %w", ssCfg.Name, err)
		}
		return existing.ID, nil
	}

	created, err := s.scalesetClient.CreateRunnerScaleSet(ctx, &scaleset.RunnerScaleSet{
		Name:          ssCfg.Name,
		RunnerGroupID: runnerGroupID,
		Labels:        labels,
		RunnerSetting: scaleset.RunnerSetting{DisableUpdate: true},
	})
	if err != nil {
		return 0, fmt.Errorf("create scale set %q: %w", ssCfg.Name, err)
	}
	return created.ID, nil
}

func (s *Service) runListenerLoop(ctx context.Context, ssCfg config.ScaleSetConfig, scaleSetID int, sched *scheduler.Scheduler) {
	maxRunners := s.cfg.Classes[ssCfg.Class].Slots
	log := s.logger.With(slog.String("scaleSet", ssCfg.Name))

	for {
		if ctx.Err() != nil {
			return
		}

		msgClient, err := s.scalesetClient.MessageSessionClient(ctx, scaleSetID, hostname(ssCfg.Name))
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
			_ = msgClient.Close(context.WithoutCancel(ctx))
			log.Error("create listener failed", slog.String("error", err.Error()))
			sleepCtx(ctx, reconnectDelay)
			continue
		}

		handler := &scaleHandler{
			ssCfg:         ssCfg,
			sessionClient: msgClient,
			scheduler:     sched,
			logger:        log,
		}

		err = l.Run(ctx, handler)
		_ = msgClient.Close(context.WithoutCancel(ctx))
		if ctx.Err() != nil {
			return
		}
		log.Warn("listener failed, reconnecting", slog.String("error", fmt.Sprint(err)), slog.Duration("in", reconnectDelay))
		sleepCtx(ctx, reconnectDelay)
	}
}

func (s *Service) launchRunner(ctx context.Context, scaleSetID int, req scheduler.LaunchRequest) error {
	runnerName := fmt.Sprintf("%s-%s", strings.TrimPrefix(req.ScaleSet, "home-"), uuid.NewString()[:8])

	jit, err := s.scalesetClient.GenerateJitRunnerConfig(ctx, &scaleset.RunnerScaleSetJitRunnerSetting{
		Name: runnerName,
	}, scaleSetID)
	if err != nil {
		return fmt.Errorf("generate JIT config: %w", err)
	}

	handle, err := s.runtime.StartRunner(ctx, docker.RunRequest{
		RunnerName:    runnerName,
		ScaleSet:      req.ScaleSet,
		Image:         req.Image,
		DindImage:     s.cfg.DindImage,
		DockerCLIPath: s.cfg.DockerCLIPath,
		JITConfig:     jit.EncodedJITConfig,
		Slot:          req.Slot.Name,
		CPUSet:        req.Slot.CPUSet,
		MemoryMiB:     req.Slot.MemMiB,
		SwapMiB:       req.Slot.Swap,
	})
	if err != nil {
		return err
	}
	defer func() {
		if rmErr := s.runtime.RemoveRunner(context.WithoutCancel(ctx), handle); rmErr != nil {
			s.logger.Warn("failed to remove runner container", slog.String("runner", runnerName), slog.String("error", rmErr.Error()))
		} else {
			s.logger.Info("runner removed", slog.String("runner", runnerName), slog.String("slot", req.Slot.Name))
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
	ssCfg         config.ScaleSetConfig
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
		h.logger.Info(
			"job started",
			slog.String("runner", jobInfo.RunnerName),
			slog.String("repo", jobInfo.RepositoryName),
			slog.String("job", jobInfo.JobDisplayName),
		)
	}

	for _, jobInfo := range msg.JobCompletedMessages {
		h.logger.Info(
			"job completed",
			slog.String("runner", jobInfo.RunnerName),
			slog.String("repo", jobInfo.RepositoryName),
			slog.String("job", jobInfo.JobDisplayName),
			slog.String("result", jobInfo.Result),
		)
	}

	if msg.Statistics != nil {
		h.scheduler.Ensure(h.ssCfg, msg.Statistics.TotalAssignedJobs)
	}
	return nil
}

func buildLabels(names []string) []scaleset.Label {
	labels := make([]scaleset.Label, len(names))
	for i, n := range names {
		labels[i] = scaleset.Label{Name: n}
	}
	return labels
}

func hostname(scaleSetName string) string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "scaler"
	}
	return fmt.Sprintf("%s-%s", host, scaleSetName)
}

func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
