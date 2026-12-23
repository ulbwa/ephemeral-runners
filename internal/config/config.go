package config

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

// Config is parsed exclusively from environment variables and CLI flags via kong.
type Config struct {
	GitHubAppID          string        `env:"GITHUB_APP_ID" required:"" help:"GitHub App Client ID / App ID."`
	GitHubPrivateKeyPath string        `env:"GITHUB_PRIVATE_KEY_PATH" default:"/config/app.pem" help:"Path to GitHub App PEM private key."`
	GitHubTargets        []string      `env:"GITHUB_TARGETS" required:"" sep:"," help:"Comma-separated list of <url>:<installationId> targets (orgs or repos)."`
	GitHubRunnerGroup    string        `env:"GITHUB_RUNNER_GROUP" default:"Default" help:"GitHub Runner Group name."`
	Prefix               string        `env:"PREFIX" default:"selfhosted" help:"Label prefix for generated scale sets."`
	ImageRepo            string        `env:"IMAGE_REPO" default:"ghcr.io/ulbwa/ephemeral-runners" help:"Container image repository for runner images."`
	DindImage            string        `env:"DIND_IMAGE" default:"docker:dind" help:"Docker-in-Docker sidecar image (empty disables dind)."`
	DockerCLIPath        string        `env:"DOCKER_CLI_PATH" default:"/usr/bin/docker" help:"Host docker CLI binary bind-mounted into runners when dind is enabled."`
	CapacityCPUs         int           `env:"CAPACITY_CPUS" default:"0" help:"Override total CPU budget (0 = auto-detect via Docker Info)."`
	CapacityMiB          int64         `env:"CAPACITY_MIB" default:"0" help:"Override total memory budget in MiB (0 = auto-detect via Docker Info)."`
	MemoryPerCoreMiB     int64         `env:"MEMORY_PER_CORE_MIB" default:"2048" help:"Memory allocated per vCPU in MiB (2048 default, 4096 matches GitHub larger runners)."`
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

// Validate checks configuration values for consistency.
func (c *Config) Validate() error {
	if _, err := c.ParseTargets(); err != nil {
		return err
	}
	if strings.TrimSpace(c.Prefix) == "" {
		return errors.New("PREFIX cannot be empty")
	}
	if strings.TrimSpace(c.ImageRepo) == "" {
		return errors.New("IMAGE_REPO cannot be empty")
	}
	if c.CapacityCPUs < 0 {
		return errors.New("CAPACITY_CPUS cannot be negative")
	}
	if c.CapacityMiB < 0 {
		return errors.New("CAPACITY_MIB cannot be negative")
	}
	if c.MemoryPerCoreMiB <= 0 {
		return errors.New("MEMORY_PER_CORE_MIB must be positive")
	}
	if c.PullInterval < 0 {
		return errors.New("PULL_INTERVAL cannot be negative")
	}
	if c.CachePruneInterval < 0 {
		return errors.New("CACHE_PRUNE_INTERVAL cannot be negative")
	}
	if c.DrainSeconds < 0 {
		return errors.New("DRAIN_SECONDS cannot be negative")
	}
	return nil
}

// ParseTargets parses GITHUB_TARGETS entries of the form <url>:<installationId>.
func (c *Config) ParseTargets() ([]Target, error) {
	if len(c.GitHubTargets) == 0 {
		return nil, errors.New("GITHUB_TARGETS requires at least one <url>:<installationId> entry")
	}
	targets := make([]Target, 0, len(c.GitHubTargets))
	seen := make(map[string]struct{}, len(c.GitHubTargets))
	for _, raw := range c.GitHubTargets {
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
			return nil, fmt.Errorf("invalid target URL %q: must start with http:// or https://", url)
		}
		id, err := strconv.ParseInt(idStr, 10, 64)
		if err != nil || id <= 0 {
			return nil, fmt.Errorf("invalid installationId in target %q", entry)
		}
		if _, dup := seen[url]; dup {
			return nil, fmt.Errorf("duplicate target URL %q", url)
		}
		seen[url] = struct{}{}
		targets = append(targets, Target{URL: url, InstallationID: id})
	}
	if len(targets) == 0 {
		return nil, errors.New("GITHUB_TARGETS requires at least one <url>:<installationId> entry")
	}
	return targets, nil
}

// BuildScaleSets generates scale set specs for every Ubuntu version and core
// size that fits within the provided host CPU and memory budget.
func (c *Config) BuildScaleSets(hostCPUs int, hostMemMiB int64) []ScaleSetSpec {
	var sizes []int
	for _, cores := range DefaultCoreSizes {
		memMiB := int64(cores) * c.MemoryPerCoreMiB
		if cores <= hostCPUs && memMiB <= hostMemMiB {
			sizes = append(sizes, cores)
		}
	}
	if len(sizes) == 0 {
		return nil
	}

	// Prefer 2core as the default size when it fits; otherwise use the largest available.
	defaultCores := sizes[len(sizes)-1]
	for _, cores := range sizes {
		if cores == 2 {
			defaultCores = 2
			break
		}
	}

	prefix := strings.Trim(strings.TrimSpace(c.Prefix), "-")
	imageRepo := strings.TrimRight(strings.TrimSpace(c.ImageRepo), "/")

	var specs []ScaleSetSpec
	for _, ver := range DefaultUbuntuVersions {
		img := fmt.Sprintf("%s:ubuntu-%s", imageRepo, ver)
		isLatest := ver == DefaultUbuntuLatest

		for _, cores := range sizes {
			memMiB := int64(cores) * c.MemoryPerCoreMiB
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
				SwapMiB:   memMiB / 2,
				Labels:    labels,
			})
		}
	}
	return specs
}

// UniqueImages returns the deduplicated list of container images referenced by specs plus DindImage.
func (c *Config) UniqueImages(specs []ScaleSetSpec) []string {
	seen := make(map[string]struct{}, len(specs)+1)
	var out []string
	for _, s := range specs {
		if _, ok := seen[s.Image]; !ok {
			seen[s.Image] = struct{}{}
			out = append(out, s.Image)
		}
	}
	if img := strings.TrimSpace(c.DindImage); img != "" {
		if _, ok := seen[img]; !ok {
			out = append(out, img)
		}
	}
	return out
}
