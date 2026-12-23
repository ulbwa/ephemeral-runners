package options

import (
	"slices"
	"testing"
)

func TestParseTargets(t *testing.T) {
	opts := &Options{
		GitHubAppID:      "123",
		GitHubTargets:    []string{"https://github.com/org-a:111", "https://github.com/user-b/:222"},
		Prefix:           "selfhosted",
		ImageRepo:        "ghcr.io/ulbwa/ephemeral-runners",
		MemoryPerCoreMiB: 2048,
		SwapRatio:        0.5,
		DefaultCores:     2,
	}
	targets, err := opts.ParseTargets()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(targets) != 2 {
		t.Fatalf("expected 2 targets, got %d", len(targets))
	}
	if targets[0].URL != "https://github.com/org-a" || targets[0].InstallationID != 111 {
		t.Fatalf("unexpected target[0]: %+v", targets[0])
	}
	if targets[1].URL != "https://github.com/user-b" || targets[1].InstallationID != 222 {
		t.Fatalf("unexpected target[1]: %+v", targets[1])
	}
}

func TestBuildScaleSetsWithMemoryPerCoreAndSwapRatio(t *testing.T) {
	// 4 vCPU / 8 GiB with 2 GiB per core -> 1core, 2core, 4core.
	opts := &Options{
		Prefix:           "selfhosted",
		ImageRepo:        "ghcr.io/ulbwa/ephemeral-runners",
		MemoryPerCoreMiB: 2048,
		SwapRatio:        0.5,
		DefaultCores:     2,
	}
	specs, effectiveDefault, clamped := opts.BuildScaleSets(4, 8192)
	if len(specs) != 9 { // 3 ubuntu versions * 3 sizes
		t.Fatalf("expected 9 scale sets, got %d", len(specs))
	}
	if effectiveDefault != 2 || clamped {
		t.Fatalf("expected effective default 2 (clamped=false), got %d (clamped=%v)", effectiveDefault, clamped)
	}

	var foundLatest bool
	for _, s := range specs {
		if s.Name == "selfhosted-ubuntu-24.04-2core" {
			if s.SwapMiB != 2048 {
				t.Fatalf("expected 2048 MiB swap for 4096 MiB RAM at ratio 0.5, got %d", s.SwapMiB)
			}
			if slices.Contains(s.Labels, "selfhosted-ubuntu-latest") &&
				slices.Contains(s.Labels, "selfhosted-ubuntu-24.04") &&
				slices.Contains(s.Labels, "selfhosted-ubuntu-latest-2core") {
				foundLatest = true
			}
		}
	}
	if !foundLatest {
		t.Fatal("expected selfhosted-ubuntu-24.04-2core to carry latest and default labels")
	}

	// Same 4 vCPU / 8 GiB host with GitHub ratio (4 GiB per core) -> only 1core and 2core fit.
	opts.MemoryPerCoreMiB = 4096
	opts.SwapRatio = 0
	opts.DefaultCores = 8
	specsGH, effectiveGH, clampedGH := opts.BuildScaleSets(4, 8192)
	if len(specsGH) != 6 { // 3 ubuntu versions * 2 sizes
		t.Fatalf("expected 6 scale sets with 4096 MiB/core, got %d", len(specsGH))
	}
	if effectiveGH != 2 || !clampedGH {
		t.Fatalf("expected default 8 to be clamped to 2 (clamped=true), got %d (clamped=%v)", effectiveGH, clampedGH)
	}
	for _, s := range specsGH {
		if s.SwapMiB != 0 {
			t.Fatalf("expected 0 swap with SwapRatio=0, got %d", s.SwapMiB)
		}
	}
}
