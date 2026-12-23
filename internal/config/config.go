package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Config holds the full scaler configuration loaded from JSON.
type Config struct {
	GitHub          GitHubConfig     `json:"github"`
	CapacityMiB     int64            `json:"capacityMiB"`
	Classes         map[string]Class `json:"classes"`
	DindImage       string           `json:"dindImage,omitempty"`
	DockerCLIPath   string           `json:"dockerCLIPath,omitempty"`
	ScaleSets       []ScaleSetConfig `json:"scaleSets"`
	RemoveScaleSets []string         `json:"removeScaleSets,omitempty"`
	DrainSeconds    int              `json:"drainSeconds,omitempty"`
	LogLevel        string           `json:"logLevel,omitempty"`
	LogFormat       string           `json:"logFormat,omitempty"`
}

// GitHubConfig holds GitHub App authentication settings for the Scale Set API.
type GitHubConfig struct {
	URL            string `json:"url"`
	AppID          string `json:"appId"`
	InstallationID int64  `json:"installationId"`
	PrivateKeyPath string `json:"privateKeyPath"`
	RunnerGroup    string `json:"runnerGroup,omitempty"`
}

// Class defines compute resources and concurrency limits for a runner size class.
type Class struct {
	CPUs      int   `json:"cpus"`
	MemoryMiB int64 `json:"memoryMiB"`
	SwapMiB   int64 `json:"swapMiB,omitempty"`
	Slots     int   `json:"slots"`
}

// ScaleSetConfig configures a single GitHub Actions Runner Scale Set.
type ScaleSetConfig struct {
	Name   string   `json:"name"`
	Image  string   `json:"image"`
	Class  string   `json:"class"`
	Labels []string `json:"labels,omitempty"`
}

// Load reads, applies defaults to, and validates the configuration file at path.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %q: %w", path, err)
	}

	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config %q: %w", path, err)
	}

	cfg.applyDefaults(filepath.Dir(path))
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}
	return &cfg, nil
}

func (c *Config) applyDefaults(baseDir string) {
	if c.GitHub.RunnerGroup == "" {
		c.GitHub.RunnerGroup = "Default"
	}
	if c.GitHub.PrivateKeyPath != "" && !filepath.IsAbs(c.GitHub.PrivateKeyPath) {
		c.GitHub.PrivateKeyPath = filepath.Join(baseDir, c.GitHub.PrivateKeyPath)
	}
	if c.DrainSeconds == 0 {
		c.DrainSeconds = 300
	}
	if c.LogLevel == "" {
		c.LogLevel = "info"
	}
	if c.LogFormat == "" {
		c.LogFormat = "text"
	}
}

// Validate checks that required fields are set and resource limits are consistent.
func (c *Config) Validate() error {
	if strings.TrimSpace(c.GitHub.URL) == "" {
		return errors.New("github.url is required")
	}
	if strings.TrimSpace(c.GitHub.AppID) == "" {
		return errors.New("github.appId is required")
	}
	if c.GitHub.InstallationID <= 0 {
		return errors.New("github.installationId must be positive")
	}
	if strings.TrimSpace(c.GitHub.PrivateKeyPath) == "" {
		return errors.New("github.privateKeyPath is required")
	}
	if c.CapacityMiB <= 0 {
		return errors.New("capacityMiB must be positive")
	}
	if len(c.Classes) == 0 {
		return errors.New("at least one resource class is required")
	}
	for name, cls := range c.Classes {
		if strings.TrimSpace(name) == "" {
			return errors.New("class name cannot be empty")
		}
		if cls.CPUs <= 0 {
			return fmt.Errorf("class %q: cpus must be positive", name)
		}
		if cls.MemoryMiB <= 0 {
			return fmt.Errorf("class %q: memoryMiB must be positive", name)
		}
		if cls.MemoryMiB > c.CapacityMiB {
			return fmt.Errorf("class %q: memoryMiB (%d) exceeds capacityMiB (%d)", name, cls.MemoryMiB, c.CapacityMiB)
		}
		if cls.SwapMiB < 0 {
			return fmt.Errorf("class %q: swapMiB cannot be negative", name)
		}
		if cls.Slots <= 0 {
			return fmt.Errorf("class %q: slots must be positive", name)
		}
	}
	if len(c.ScaleSets) == 0 {
		return errors.New("at least one scale set is required")
	}
	seen := make(map[string]struct{}, len(c.ScaleSets))
	for _, ss := range c.ScaleSets {
		if strings.TrimSpace(ss.Name) == "" {
			return errors.New("scaleSet name cannot be empty")
		}
		if _, dup := seen[ss.Name]; dup {
			return fmt.Errorf("duplicate scaleSet name %q", ss.Name)
		}
		seen[ss.Name] = struct{}{}
		if strings.TrimSpace(ss.Image) == "" {
			return fmt.Errorf("scaleSet %q: image is required", ss.Name)
		}
		if _, ok := c.Classes[ss.Class]; !ok {
			return fmt.Errorf("scaleSet %q: unknown class %q", ss.Name, ss.Class)
		}
	}
	if c.DrainSeconds < 0 {
		return errors.New("drainSeconds cannot be negative")
	}
	return nil
}

// EffectiveLabels returns deduplicated labels including the scale set name first.
func (s ScaleSetConfig) EffectiveLabels() []string {
	out := []string{s.Name}
	seen := map[string]struct{}{s.Name: {}}
	for _, l := range s.Labels {
		l = strings.TrimSpace(l)
		if l == "" {
			continue
		}
		if _, ok := seen[l]; ok {
			continue
		}
		seen[l] = struct{}{}
		out = append(out, l)
	}
	return out
}
