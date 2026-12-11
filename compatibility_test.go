package eventdetection_test

import (
	"encoding/json"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
)

// TestModuleCompatibilityContract pins the public module setup: its path, the
// Go 1.25 floor, dependencies on the public modules only, and no toolchain,
// replace or workspace files that would leak into consumers' builds.
func TestModuleCompatibilityContract(t *testing.T) {
	command := exec.Command("go", "mod", "edit", "-json")
	command.Env = append(os.Environ(), "GOWORK=off")
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("go mod edit -json: %v\n%s", err, output)
	}
	var module struct {
		Module struct {
			Path string
		}
		Go      string
		Require []struct {
			Path string
		}
		Replace   []json.RawMessage
		Toolchain *json.RawMessage
	}
	if err := json.Unmarshal(output, &module); err != nil {
		t.Fatal(err)
	}
	if module.Module.Path != "github.com/justusperillieux/event-detection" {
		t.Errorf("module path = %q, want github.com/justusperillieux/event-detection", module.Module.Path)
	}
	if module.Go != "1.25" {
		t.Errorf("go directive = %q, want 1.25", module.Go)
	}
	if module.Toolchain != nil {
		t.Error("go.mod must not contain a toolchain directive")
	}
	if len(module.Replace) != 0 {
		t.Errorf("replace directives = %d, want 0", len(module.Replace))
	}
	publicModules := 0
	for _, requirement := range module.Require {
		if strings.HasPrefix(requirement.Path, "github.com/justusschock/") {
			t.Errorf("go.mod requires former private module %s", requirement.Path)
		}
		if strings.HasPrefix(requirement.Path, "github.com/justusperillieux/") {
			publicModules++
		}
	}
	if publicModules == 0 {
		t.Error("go.mod has no github.com/justusperillieux/* dependencies")
	}
	for _, workspace := range []string{"go.work", "go.work.sum"} {
		if _, err := os.Stat(workspace); !os.IsNotExist(err) {
			t.Fatalf("%s exists or could not be checked: %v", workspace, err)
		}
	}
}

// TestGitHubActionsCompatibilityContract requires CI to test the supported Go
// releases with the race detector and golangci-lint, to pin every action to a
// full commit SHA, and to need no secrets or private-module configuration.
func TestGitHubActionsCompatibilityContract(t *testing.T) {
	contents, err := os.ReadFile(".github/workflows/ci.yml")
	if err != nil {
		t.Fatal(err)
	}
	workflow := string(contents)
	for _, snippet := range []string{
		"'1.25.x'",
		"'oldstable'",
		"'stable'",
		"persist-credentials: false",
		"go mod verify",
		"go vet ./...",
		"go test -race -count=1 ./...",
		"golangci/golangci-lint-action@",
	} {
		if !strings.Contains(workflow, snippet) {
			t.Errorf("CI workflow does not contain %q", snippet)
		}
	}
	for _, forbidden := range []string{"pull_request_target", "secrets.", "GOPRIVATE", "GONOSUMDB"} {
		if strings.Contains(workflow, forbidden) {
			t.Errorf("CI workflow must not contain %q", forbidden)
		}
	}
	pinned := regexp.MustCompile(`^uses: [\w.-]+/[\w./-]+@[0-9a-f]{40} # v\S+$`)
	for _, line := range strings.Split(workflow, "\n") {
		line = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line), "- "))
		if strings.HasPrefix(line, "uses:") && !pinned.MatchString(line) {
			t.Errorf("CI action is not pinned to a full commit SHA: %q", line)
		}
	}
}

// TestRepositoryArtifactIgnoreContract keeps workspace files out of the
// repository and requirements and decisions in it.
func TestRepositoryArtifactIgnoreContract(t *testing.T) {
	contents, err := os.ReadFile(".gitignore")
	if err != nil {
		t.Fatal(err)
	}
	patterns := make(map[string]bool)
	for _, line := range strings.Split(string(contents), "\n") {
		patterns[strings.TrimSpace(line)] = true
	}
	for _, required := range []string{"go.work", "go.work.sum"} {
		if !patterns[required] {
			t.Errorf(".gitignore does not contain %q", required)
		}
	}
	for _, forbidden := range []string{"docs/", "docs/**/*.md"} {
		if patterns[forbidden] {
			t.Errorf(".gitignore must not ignore %q: PRDs and ADRs are committed", forbidden)
		}
	}
}

// TestREADMEInstallationContract keeps the installation instructions those of
// a public module.
func TestREADMEInstallationContract(t *testing.T) {
	contents, err := os.ReadFile("README.md")
	if err != nil {
		t.Fatal(err)
	}
	readme := string(contents)
	for _, required := range []string{
		"go get github.com/justusperillieux/event-detection@v0.1.1",
		"Go 1.25 or newer",
	} {
		if !strings.Contains(readme, required) {
			t.Errorf("README does not contain %q", required)
		}
	}
	for _, forbidden := range []string{"GOPRIVATE", "GONOSUMDB", "github.com/justusschock/"} {
		if strings.Contains(readme, forbidden) {
			t.Errorf("README must not mention %q", forbidden)
		}
	}
}
