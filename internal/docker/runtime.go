package docker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/api/types/image"
	"github.com/docker/docker/api/types/mount"
	"github.com/docker/docker/api/types/volume"
	"github.com/docker/docker/client"
	"github.com/docker/docker/errdefs"
)

const (
	dindSocketDir  = "/run/dind"
	dindSocketPath = "/run/dind/docker.sock"
	toolCacheDir   = "/opt/hostedtoolcache"
	dockerGroupID  = "2375"
)

// RunRequest describes a single ephemeral runner container (plus optional dind sidecar).
type RunRequest struct {
	RunnerName    string
	ScaleSet      string
	Image         string
	DindImage     string
	DockerCLIPath string
	JITConfig     string
	Slot          string
	CPUs          int
	CPUSet        string
	MemoryMiB     int64
	SwapMiB       int64
}

// Handle identifies the container(s) created for a single runner job.
type Handle struct {
	RunnerID string
	DindID   string
}

// Runtime manages ephemeral runner containers via the local Docker Engine API.
type Runtime struct {
	client *client.Client
	logger *slog.Logger
}

// NewRuntime creates a Runtime using the standard Docker environment (e.g. /var/run/docker.sock).
func NewRuntime(logger *slog.Logger) (*Runtime, error) {
	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		return nil, fmt.Errorf("create docker client: %w", err)
	}
	return &Runtime{client: cli, logger: logger}, nil
}

// Close closes the underlying Docker API client.
func (r *Runtime) Close() error {
	return r.client.Close()
}

// HostResources auto-detects available CPUs and exact total memory in MiB
// without rounding up so the scheduler never overcommits host RAM.
func (r *Runtime) HostResources(ctx context.Context) (cpus int, memMiB int64, err error) {
	info, err := r.client.Info(ctx)
	if err != nil {
		return 0, 0, fmt.Errorf("query docker info: %w", err)
	}
	memMiB = info.MemTotal / (1024 * 1024)
	return info.NCPU, memMiB, nil
}

// EnsureImage implements pull-if-missing: if ref is already present locally it
// returns immediately without contacting the registry; otherwise it pulls ref.
func (r *Runtime) EnsureImage(ctx context.Context, ref string) error {
	_, err := r.client.ImageInspect(ctx, ref)
	if err == nil {
		return nil
	}
	if !errdefs.IsNotFound(err) {
		return fmt.Errorf("inspect image %q: %w", ref, err)
	}
	return r.pullImage(ctx, ref)
}

// PullImages refreshes all listed images in the background and prunes dangling layers.
func (r *Runtime) PullImages(ctx context.Context, refs []string) {
	for _, ref := range refs {
		if ctx.Err() != nil {
			return
		}
		if err := r.pullImage(ctx, ref); err != nil {
			r.logger.Warn("background image pull failed", slog.String("image", ref), slog.String("error", err.Error()))
		}
	}
	if _, err := r.client.ImagesPrune(ctx, filters.NewArgs(filters.Arg("dangling", "true"))); err != nil && ctx.Err() == nil {
		r.logger.Warn("background image prune failed", slog.String("error", err.Error()))
	}
}

// PruneCacheVolumes removes unused ghr-* cache volumes created by the scaler
// and prunes dangling images. Volumes still attached to any container are skipped.
func (r *Runtime) PruneCacheVolumes(ctx context.Context) {
	vols, err := r.client.VolumeList(ctx, volume.ListOptions{
		Filters: filters.NewArgs(filters.Arg("label", "ephemeral-runners.managed=true")),
	})
	if err != nil {
		r.logger.Warn("cache prune: failed to list volumes", slog.String("error", err.Error()))
		return
	}

	removed, skipped := 0, 0
	for _, v := range vols.Volumes {
		if ctx.Err() != nil {
			return
		}
		if v == nil || v.Name == "" {
			continue
		}
		containers, err := r.client.ContainerList(ctx, container.ListOptions{
			All:     true,
			Filters: filters.NewArgs(filters.Arg("volume", v.Name)),
		})
		if err != nil {
			r.logger.Debug("cache prune: failed to check volume usage", slog.String("volume", v.Name), slog.String("error", err.Error()))
			skipped++
			continue
		}
		if len(containers) > 0 {
			skipped++
			continue
		}
		if err := r.client.VolumeRemove(ctx, v.Name, false); err != nil {
			r.logger.Debug("cache prune: failed to remove volume", slog.String("volume", v.Name), slog.String("error", err.Error()))
			skipped++
			continue
		}
		removed++
	}

	if _, err := r.client.ImagesPrune(ctx, filters.NewArgs(filters.Arg("dangling", "true"))); err != nil && ctx.Err() == nil {
		r.logger.Warn("cache prune: image prune failed", slog.String("error", err.Error()))
	}
	r.logger.Info("cache volumes pruned", slog.Int("removed", removed), slog.Int("skipped", skipped))
}

func (r *Runtime) pullImage(ctx context.Context, ref string) error {
	r.logger.Info("pulling image", slog.String("image", ref))
	rc, err := r.client.ImagePull(ctx, ref, image.PullOptions{})
	if err != nil {
		return fmt.Errorf("pull image %q: %w", ref, err)
	}
	defer func() { _ = rc.Close() }()

	if _, err := io.Copy(io.Discard, rc); err != nil {
		return fmt.Errorf("read pull stream for %q: %w", ref, err)
	}
	return nil
}

// StartRunner creates and starts an ephemeral runner container (and optional dind sidecar).
func (r *Runtime) StartRunner(ctx context.Context, req RunRequest) (*Handle, error) {
	if err := r.EnsureImage(ctx, req.Image); err != nil {
		return nil, err
	}

	handle := &Handle{}
	labels := map[string]string{
		"ephemeral-runners.managed":   "true",
		"ephemeral-runners.scale-set": req.ScaleSet,
		"ephemeral-runners.slot":      req.Slot,
		"ephemeral-runners.runner":    req.RunnerName,
	}

	toolCacheVol := fmt.Sprintf("ghr-%s-toolcache-%s", req.Slot, shortHash(req.Image))
	if err := r.ensureVolume(ctx, toolCacheVol, labels); err != nil {
		return nil, err
	}

	env := []string{
		"ACTIONS_RUNNER_INPUT_JITCONFIG=" + req.JITConfig,
	}
	mounts := []mount.Mount{
		{
			Type:   mount.TypeVolume,
			Source: toolCacheVol,
			Target: toolCacheDir,
		},
	}

	memBytes := req.MemoryMiB * 1024 * 1024
	memSwapBytes := (req.MemoryMiB + req.SwapMiB) * 1024 * 1024

	if req.DindImage != "" {
		dindID, dindRunVol, err := r.startDind(ctx, req, labels)
		if err != nil {
			return nil, err
		}
		handle.DindID = dindID
		env = append(env, "DOCKER_HOST=unix://"+dindSocketPath)
		mounts = append(mounts, mount.Mount{
			Type:   mount.TypeVolume,
			Source: dindRunVol,
			Target: dindSocketDir,
		})
		if req.DockerCLIPath != "" {
			mounts = append(mounts, mount.Mount{
				Type:     mount.TypeBind,
				Source:   req.DockerCLIPath,
				Target:   "/usr/local/bin/docker",
				ReadOnly: true,
			})
		}
	}

	resources := container.Resources{
		Memory:     memBytes,
		MemorySwap: memSwapBytes,
	}
	if req.CPUSet != "" {
		resources.CpusetCpus = req.CPUSet
	} else if req.CPUs > 0 {
		// Overcommit mode: allow bursting up to req.CPUs while guaranteeing fair
		// relative weight via CFS CPUShares when multiple runners share cores.
		resources.NanoCPUs = int64(req.CPUs) * 1e9
		resources.CPUShares = int64(req.CPUs) * 1024
	}

	resp, err := r.client.ContainerCreate(
		ctx,
		&container.Config{
			Image:  req.Image,
			Env:    env,
			Labels: labels,
		},
		&container.HostConfig{
			Mounts:    mounts,
			Resources: resources,
		},
		nil,
		nil,
		req.RunnerName,
	)
	if err != nil {
		if rmErr := r.RemoveRunner(context.WithoutCancel(ctx), handle); rmErr != nil {
			r.logger.Warn("failed to clean up after create error", slog.String("runner", req.RunnerName), slog.String("error", rmErr.Error()))
		}
		return nil, fmt.Errorf("create runner container %q: %w", req.RunnerName, err)
	}
	handle.RunnerID = resp.ID

	if err := r.client.ContainerStart(ctx, resp.ID, container.StartOptions{}); err != nil {
		if rmErr := r.RemoveRunner(context.WithoutCancel(ctx), handle); rmErr != nil {
			r.logger.Warn("failed to clean up after start error", slog.String("runner", req.RunnerName), slog.String("error", rmErr.Error()))
		}
		return nil, fmt.Errorf("start runner container %q: %w", req.RunnerName, err)
	}
	return handle, nil
}

func (r *Runtime) startDind(ctx context.Context, req RunRequest, labels map[string]string) (string, string, error) {
	if err := r.EnsureImage(ctx, req.DindImage); err != nil {
		return "", "", err
	}

	dockerVol := fmt.Sprintf("ghr-%s-docker", req.Slot)
	runVol := fmt.Sprintf("ghr-%s-run", req.Slot)
	if err := r.ensureVolume(ctx, dockerVol, labels); err != nil {
		return "", "", err
	}
	if err := r.ensureVolume(ctx, runVol, labels); err != nil {
		return "", "", err
	}

	dindResources := container.Resources{}
	if req.CPUSet != "" {
		dindResources.CpusetCpus = req.CPUSet
	} else if req.CPUs > 0 {
		dindResources.NanoCPUs = int64(req.CPUs) * 1e9
		dindResources.CPUShares = int64(req.CPUs) * 1024
	}

	dindName := req.RunnerName + "-dind"
	resp, err := r.client.ContainerCreate(
		ctx,
		&container.Config{
			Image: req.DindImage,
			Cmd: []string{
				"dockerd",
				"-H", "unix://" + dindSocketPath,
				"--group", dockerGroupID,
				"--tls=false",
			},
			Labels: labels,
		},
		&container.HostConfig{
			Privileged: true,
			Mounts: []mount.Mount{
				{Type: mount.TypeVolume, Source: dockerVol, Target: "/var/lib/docker"},
				{Type: mount.TypeVolume, Source: runVol, Target: dindSocketDir},
			},
			Resources: dindResources,
		},
		nil,
		nil,
		dindName,
	)
	if err != nil {
		return "", "", fmt.Errorf("create dind container %q: %w", dindName, err)
	}
	if err := r.client.ContainerStart(ctx, resp.ID, container.StartOptions{}); err != nil {
		if rmErr := r.client.ContainerRemove(context.WithoutCancel(ctx), resp.ID, container.RemoveOptions{Force: true}); rmErr != nil {
			r.logger.Warn("failed to remove failed dind container", slog.String("dind", dindName), slog.String("error", rmErr.Error()))
		}
		return "", "", fmt.Errorf("start dind container %q: %w", dindName, err)
	}
	return resp.ID, runVol, nil
}

// WaitRunner blocks until the runner container exits or ctx is cancelled.
func (r *Runtime) WaitRunner(ctx context.Context, handle *Handle) (int64, error) {
	statusCh, errCh := r.client.ContainerWait(ctx, handle.RunnerID, container.WaitConditionNotRunning)
	select {
	case err := <-errCh:
		if err != nil {
			return -1, err
		}
		return 0, nil
	case res := <-statusCh:
		if res.Error != nil && res.Error.Message != "" {
			return res.StatusCode, fmt.Errorf("runner wait error: %s", res.Error.Message)
		}
		return res.StatusCode, nil
	case <-ctx.Done():
		return -1, ctx.Err()
	}
}

// RemoveRunner stops and removes the runner container and its optional dind sidecar.
func (r *Runtime) RemoveRunner(ctx context.Context, handle *Handle) error {
	if handle == nil {
		return nil
	}
	removeCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	var firstErr error
	for _, id := range []string{handle.RunnerID, handle.DindID} {
		if id == "" {
			continue
		}
		err := r.client.ContainerRemove(removeCtx, id, container.RemoveOptions{
			Force:         true,
			RemoveVolumes: false,
		})
		if err != nil && !errdefs.IsNotFound(err) && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (r *Runtime) ensureVolume(ctx context.Context, name string, labels map[string]string) error {
	_, err := r.client.VolumeInspect(ctx, name)
	if err == nil {
		return nil
	}
	if !errdefs.IsNotFound(err) {
		return fmt.Errorf("inspect volume %q: %w", name, err)
	}
	_, err = r.client.VolumeCreate(ctx, volume.CreateOptions{
		Name:   name,
		Labels: labels,
	})
	if err != nil {
		return fmt.Errorf("create volume %q: %w", name, err)
	}
	return nil
}

func shortHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:4])
}
