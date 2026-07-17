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
