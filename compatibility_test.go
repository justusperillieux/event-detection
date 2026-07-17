package eventdetection_test

import (
	"encoding/json"
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestModuleCompatibilityContract(t *testing.T) {
	output, err := exec.Command("go", "mod", "edit", "-json").CombinedOutput()
	if err != nil {
		t.Fatalf("go mod edit -json: %v\n%s", err, output)
	}
	var module struct {
		Go      string
		Require []struct {
			Path    string
			Version string
		}
		Replace []json.RawMessage
	}
	if err := json.Unmarshal(output, &module); err != nil {
		t.Fatal(err)
	}
	if module.Go != "1.22" {
		t.Errorf("go directive = %q, want 1.22", module.Go)
	}
	for _, requirement := range module.Require {
		if strings.HasPrefix(requirement.Path, "github.com/justusschock/go-") && requirement.Version != "v0.2.0" {
			t.Errorf("%s version = %q, want v0.2.0", requirement.Path, requirement.Version)
		}
	}
	if len(module.Replace) != 0 {
		t.Fatalf("replace directives = %d, want 0", len(module.Replace))
	}
	for _, workspace := range []string{"go.work", "go.work.sum"} {
		if _, err := os.Stat(workspace); !os.IsNotExist(err) {
			t.Fatalf("%s exists or could not be checked: %v", workspace, err)
		}
	}
}

func TestGitHubActionsCompatibilityContract(t *testing.T) {
	contents, err := os.ReadFile(".github/workflows/ci.yml")
	if err != nil {
		t.Fatal(err)
	}
	workflow := string(contents)
	required := []string{
		"actions/checkout@v6",
		"actions/setup-go@v6",
		"'1.22.x'",
		"'1.23.x'",
		"'1.24.x'",
		"'1.25.x'",
		"'1.26.x'",
		"secrets.GO_MODULES_TOKEN",
		"GIT_CONFIG_COUNT: 1",
		"GIT_CONFIG_KEY_0:",
		"GIT_CONFIG_VALUE_0: https://github.com/",
		"GOPRIVATE: github.com/justusschock/*",
		"GONOSUMDB: github.com/justusschock/*",
		"go mod download",
		"go mod verify",
		"go vet ./...",
		"go test -race ./... -count=1",
		"go test ./... -run '^Example' -count=1",
	}
	for _, snippet := range required {
		if !strings.Contains(workflow, snippet) {
			t.Errorf("CI workflow does not contain %q", snippet)
		}
	}
	for _, forbidden := range []string{"set -x", "printenv", "echo $GO_MODULES_TOKEN", "echo ${GO_MODULES_TOKEN}", "git config --global"} {
		if strings.Contains(workflow, forbidden) {
			t.Errorf("CI workflow could expose the module token via %q", forbidden)
		}
	}
}

func TestRepositoryArtifactIgnoreContract(t *testing.T) {
	contents, err := os.ReadFile(".gitignore")
	if err != nil {
		t.Fatal(err)
	}
	patterns := make(map[string]bool)
	for _, line := range strings.Split(string(contents), "\n") {
		patterns[strings.TrimSpace(line)] = true
	}
	for _, required := range []string{"docs/**/*.md", ".superpowers/"} {
		if !patterns[required] {
			t.Errorf(".gitignore does not contain %q", required)
		}
	}
}
