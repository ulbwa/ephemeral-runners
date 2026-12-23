package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadAndValidate(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.json")
	raw := `{
		"github": {
			"url": "https://github.com/example/repo",
			"appId": "12345",
			"installationId": 67890,
			"privateKeyPath": "app.pem"
		},
		"capacityMiB": 8192,
		"classes": {
			"2core": { "cpus": 2, "memoryMiB": 4096, "swapMiB": 2048, "slots": 2 }
		},
		"scaleSets": [
			{ "name": "linux-2core", "image": "ghcr.io/ulbwa/ephemeral-runners:ubuntu-24.04", "class": "2core", "labels": ["linux", "linux-2core"] }
		]
	}`
	if err := os.WriteFile(cfgPath, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.GitHub.RunnerGroup != "Default" {
		t.Fatalf("expected Default runner group, got %q", cfg.GitHub.RunnerGroup)
	}
	if want := filepath.Join(dir, "app.pem"); cfg.GitHub.PrivateKeyPath != want {
		t.Fatalf("expected resolved key path %q, got %q", want, cfg.GitHub.PrivateKeyPath)
	}
	if cfg.DrainSeconds != 300 {
		t.Fatalf("expected default drainSeconds 300, got %d", cfg.DrainSeconds)
	}
	labels := cfg.ScaleSets[0].EffectiveLabels()
	if len(labels) != 2 || labels[0] != "linux-2core" || labels[1] != "linux" {
		t.Fatalf("unexpected labels: %v", labels)
	}
}

func TestValidateRejectsOversizedClass(t *testing.T) {
	cfg := &Config{
		GitHub:      GitHubConfig{URL: "https://github.com/org", AppID: "1", InstallationID: 1, PrivateKeyPath: "/app.pem"},
		CapacityMiB: 2048,
		Classes:     map[string]Class{"big": {CPUs: 2, MemoryMiB: 4096, Slots: 1}},
		ScaleSets:   []ScaleSetConfig{{Name: "s", Image: "img", Class: "big"}},
	}
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error when class memoryMiB exceeds capacityMiB")
	}
}
