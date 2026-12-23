package options

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

var (
	// DefaultUbuntuVersions are the Ubuntu runner images published by this repo.
	DefaultUbuntuVersions = []string{"22.04", "24.04", "26.04"}
	// DefaultUbuntuLatest is the version targeted by <prefix>-ubuntu-latest labels.
	DefaultUbuntuLatest = "24.04"
	// DefaultCoreSizes mirrors GitHub's larger runner sizing (plus 1core for small VMs).
	DefaultCoreSizes = []int{1, 2, 4, 8, 16, 32, 64}
)

// Target represents a single GitHub organization or repository installation.
type Target struct {
	URL            string
	InstallationID int64
}

// Options is parsed exclusively from environment variables and CLI flags via kong.
type Options struct {
	GitHubAppID          string        `env:"GITHUB_APP_ID" required:"" help:"GitHub App Client ID / App ID."`
	GitHubPrivateKeyPath string        `env:"GITHUB_PRIVATE_KEY_PATH" default:"/secrets/app.pem" help:"Path to GitHub App PEM private key."`
	GitHubTargets        []string      `env:"GITHUB_TARGETS" required:"" sep:"," help:"Comma-separated list of <url>:<installationId> targets (orgs or repos)."`
	GitHubRunnerGroup    string        `env:"GITHUB_RUNNER_GROUP" default:"Default" help:"GitHub Runner Group name."`
	Prefix               string        `env:"PREFIX" default:"selfhosted" help:"Label prefix for generated scale sets."`
	ImageRepo            string        `env:"IMAGE_REPO" default:"ghcr.io/ulbwa/ephemeral-runners" help:"Container image repository for runner images."`
	DindImage            string        `env:"DIND_IMAGE" default:"docker:dind" help:"Docker-in-Docker sidecar image (empty disables dind)."`
	DockerCLIPath        string        `env:"DOCKER_CLI_PATH" default:"/usr/bin/docker" help:"Host docker CLI binary bind-mounted into runners when dind is enabled."`
	CapacityCPUs         int           `env:"CAPACITY_CPUS" default:"0" help:"Override total CPU budget (0 = auto-detect via Docker Info)."`
	CPUAllocRatio        float64       `env:"CPU_ALLOC_RATIO" default:"1.0" help:"Guaranteed share of a physical core per runner vCPU (1.0 = exclusive pinning, 0.5 = 2x overcommit)."`
	CapacityMiB          int64         `env:"CAPACITY_MIB" default:"0" help:"Override total memory budget in MiB (0 = auto-detect via Docker Info)."`
	MemoryPerCoreMiB     int64         `env:"MEMORY_PER_CORE_MIB" default:"2048" help:"Memory allocated per vCPU in MiB (2048 default, 4096 matches GitHub larger runners)."`
	SwapRatio            float64       `env:"SWAP_RATIO" default:"0.5" help:"Swap allocated relative to runner memory (0 disables swap, 0.5 = 50%, 1.0 = 100%)."`
	DefaultCores         int           `env:"DEFAULT_CORES" default:"2" help:"Default vCPU size for <prefix>-ubuntu-latest and <prefix>-ubuntu-<ver> (clamped with warning if larger than host)."`
	PullInterval         time.Duration `env:"PULL_INTERVAL" default:"10m" help:"Background interval to refresh runner images and prune dangling layers (0 disables)."`
	CachePruneInterval   time.Duration `env:"CACHE_PRUNE_INTERVAL" default:"24h" help:"Background interval to remove unused ghr-* cache volumes (0 disables)."`
	DrainSeconds         int           `env:"DRAIN_SECONDS" default:"300" help:"Seconds to wait for active runners on shutdown."`
	LogLevel             string        `env:"LOG_LEVEL" default:"info" help:"Log level (debug, info, warn, error)."`
	LogFormat            string        `env:"LOG_FORMAT" default:"text" help:"Log format (text, json)."`
}

// ScaleSetSpec describes a single auto-generated runner scale set.
type ScaleSetSpec struct {
	Name      string
	Image     string
	CPUs      int
	MemoryMiB int64
	SwapMiB   int64
	Labels    []string
}

// Validate checks option values for consistency.
func (o *Options) Validate() error {
	if _, err := o.ParseTargets(); err != nil {
		return err
	}
	if strings.TrimSpace(o.Prefix) == "" {
		return errors.New("prefix cannot be empty")
	}
	if strings.TrimSpace(o.ImageRepo) == "" {
		return errors.New("image repo cannot be empty")
	}
	if o.CapacityCPUs < 0 {
		return errors.New("capacity cpus cannot be negative")
	}
	if o.CPUAllocRatio <= 0 || o.CPUAllocRatio > 1 {
		return errors.New("cpu alloc ratio must be between 0 (exclusive) and 1 (inclusive)")
	}
	if o.CapacityMiB < 0 {
		return errors.New("capacity mib cannot be negative")
	}
	if o.MemoryPerCoreMiB <= 0 {
		return errors.New("memory per core mib must be positive")
	}
	if o.SwapRatio < 0 {
		return errors.New("swap ratio cannot be negative")
	}
	if o.DefaultCores <= 0 {
		return errors.New("default cores must be positive")
	}
	if o.PullInterval < 0 {
		return errors.New("pull interval cannot be negative")
	}
	if o.CachePruneInterval < 0 {
		return errors.New("cache prune interval cannot be negative")
	}
	if o.DrainSeconds < 0 {
		return errors.New("drain seconds cannot be negative")
	}
	return nil
}

// ParseTargets parses GITHUB_TARGETS entries of the form <url>:<installationId>.
func (o *Options) ParseTargets() ([]Target, error) {
	if len(o.GitHubTargets) == 0 {
		return nil, errors.New("github targets requires at least one <url>:<installationId> entry")
	}

	targets := make([]Target, 0, len(o.GitHubTargets))
	seen := make(map[string]struct{}, len(o.GitHubTargets))
	for _, raw := range o.GitHubTargets {
		entry := strings.TrimSpace(raw)
		if entry == "" {
			continue
		}
		idx := strings.LastIndex(entry, ":")
		if idx <= 0 || idx == len(entry)-1 {
			return nil, fmt.Errorf("invalid target %q: expected <url>:<installationId>", entry)
		}
		url := strings.TrimRight(strings.TrimSpace(entry[:idx]), "/")
		idStr := strings.TrimSpace(entry[idx+1:])
		if !strings.HasPrefix(url, "https://") && !strings.HasPrefix(url, "http://") {
			return nil, fmt.Errorf("invalid target url %q: must start with http:// or https://", url)
		}
		id, err := strconv.ParseInt(idStr, 10, 64)
		if err != nil || id <= 0 {
			return nil, fmt.Errorf("invalid installation id in target %q", entry)
		}
		if _, dup := seen[url]; dup {
			return nil, fmt.Errorf("duplicate target url %q", url)
		}
		seen[url] = struct{}{}
		targets = append(targets, Target{URL: url, InstallationID: id})
	}
	if len(targets) == 0 {
		return nil, errors.New("github targets requires at least one <url>:<installationId> entry")
	}
	return targets, nil
}

// BuildScaleSets generates scale set specs for every Ubuntu version and core
// size that fits within the provided host CPU and memory budget.
// It also returns the effective default core size and whether DefaultCores was
// clamped down to fit the host.
func (o *Options) BuildScaleSets(hostCPUs int, hostMemMiB int64) ([]ScaleSetSpec, int, bool) {
	sizes := make([]int, 0, len(DefaultCoreSizes))
	for _, cores := range DefaultCoreSizes {
		memMiB := int64(cores) * o.MemoryPerCoreMiB
		if cores <= hostCPUs && memMiB <= hostMemMiB {
			sizes = append(sizes, cores)
		}
	}
	if len(sizes) == 0 {
		return []ScaleSetSpec{}, 0, false
	}

	maxCores := sizes[len(sizes)-1]
	defaultCores := 0
	for _, cores := range sizes {
		if cores == o.DefaultCores {
			defaultCores = cores
			break
		}
	}
	clamped := false
	if defaultCores == 0 {
		defaultCores = maxCores
		clamped = true
	}

	prefix := strings.Trim(strings.TrimSpace(o.Prefix), "-")
	imageRepo := strings.TrimRight(strings.TrimSpace(o.ImageRepo), "/")

	specs := make([]ScaleSetSpec, 0, len(DefaultUbuntuVersions)*len(sizes))
	for _, ver := range DefaultUbuntuVersions {
		img := fmt.Sprintf("%s:ubuntu-%s", imageRepo, ver)
		isLatest := ver == DefaultUbuntuLatest

		for _, cores := range sizes {
			memMiB := int64(cores) * o.MemoryPerCoreMiB
			swapMiB := int64(float64(memMiB) * o.SwapRatio)
			name := fmt.Sprintf("%s-ubuntu-%s-%dcore", prefix, ver, cores)
			labels := []string{name}

			if cores == defaultCores {
				labels = append(labels, fmt.Sprintf("%s-ubuntu-%s", prefix, ver))
				if isLatest {
					labels = append(labels, fmt.Sprintf("%s-ubuntu-latest", prefix))
				}
			}
			if isLatest {
				labels = append(labels, fmt.Sprintf("%s-ubuntu-latest-%dcore", prefix, cores))
			}

			specs = append(specs, ScaleSetSpec{
				Name:      name,
				Image:     img,
				CPUs:      cores,
				MemoryMiB: memMiB,
				SwapMiB:   swapMiB,
				Labels:    labels,
			})
		}
	}
	return specs, defaultCores, clamped
}

// UniqueImages returns the deduplicated list of container images referenced by specs plus DindImage.
func (o *Options) UniqueImages(specs []ScaleSetSpec) []string {
	seen := make(map[string]struct{}, len(specs)+1)
	out := make([]string, 0, len(specs)+1)
	for _, s := range specs {
		if _, ok := seen[s.Image]; !ok {
			seen[s.Image] = struct{}{}
			out = append(out, s.Image)
		}
	}
	if img := strings.TrimSpace(o.DindImage); img != "" {
		if _, ok := seen[img]; !ok {
			out = append(out, img)
		}
	}
	return out
}
