package framework_test

import (
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// Copy ONLY the reusable modules. GOPROXY=off and GOWORK=off prove they do not
// accidentally need sibling database modules or the enclosing workspace.
func TestReusableModulesInIndependentCheckout(t *testing.T) {
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	target := t.TempDir()
	for _, name := range []string{"db-cluster"} {
		source := filepath.Join(root, name)
		destination := filepath.Join(target, name)
		err = filepath.WalkDir(source, func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			rel, err := filepath.Rel(source, path)
			if err != nil {
				return err
			}
			out := filepath.Join(destination, rel)
			if entry.IsDir() {
				return os.MkdirAll(out, 0755)
			}
			b, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			return os.WriteFile(out, b, 0644)
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct{ module, example string }{{"db-cluster", "counter"}, {"db-cluster", "workers"}} {
		for _, args := range [][]string{{"list", "-m", "all"}, {"run", "./examples/" + c.example}} {
			cmd := exec.Command("go", args...)
			cmd.Dir = filepath.Join(target, c.module)
			cmd.Env = append(os.Environ(), "GOWORK=off", "GOPROXY=off", "GOSUMDB=off")
			output, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("isolated %s: %v\n%s", c.module, err, output)
			}
			if args[0] == "list" {
				if lines := strings.Fields(string(output)); len(lines) != 1 {
					t.Fatalf("unexpected dependency modules: %s", output)
				}
			}
		}
	}
}
