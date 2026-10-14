// Package museum holds classic bugs as patches. Each one is applied to a copy of the
// repository, and the simulator must catch it with the check that the patch names.
package museum

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestSimulatorCatchesEveryBug(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and simulates a copy of the repository for every bug")
	}
	patches, err := filepath.Glob("*.patch")
	if err != nil || len(patches) == 0 {
		t.Fatalf("no patches found: %v", err)
	}
	for _, name := range patches {
		t.Run(strings.TrimSuffix(name, ".patch"), func(t *testing.T) {
			t.Parallel()
			patch, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			field := func(name string) string {
				m := regexp.MustCompile(`(?m)^` + name + `: (.+)$`).FindSubmatch(patch)
				if m == nil {
					t.Fatalf("the patch has no line %q", name+": ...")
				}
				return string(m[1])
			}
			check := field("Caught by")

			dir := t.TempDir()
			copyRepository(t, dir)
			abs, err := filepath.Abs(name)
			if err != nil {
				t.Fatal(err)
			}
			if out, err := run(t, dir, "git", "apply", abs); err != nil {
				t.Fatalf("the patch no longer applies, adapt it to the code: %v\n%s", err, out)
			}
			if out, err := run(t, dir, "go", "build", "-o", "sim", "./cmd/sim"); err != nil {
				t.Fatalf("the patched code does not build: %v\n%s", err, out)
			}
			out, err := run(t, dir, "./sim", "-profile", field("Profile"), "-runs", field("Runs"))
			if err == nil || !strings.Contains(out, "sim: "+check) {
				t.Fatalf("campaign ended with %v, want a violation of %q:\n%s", err, check, out)
			}
			t.Log(lastLines(out, 4))
			if out, err := run(t, dir, "./sim", "-plan", "failure.json"); err == nil || !strings.Contains(out, "sim: "+check) {
				t.Errorf("the shrunk plan ended with %v, want the same violation:\n%s", err, out)
			}
		})
	}
}

// copyRepository copies what the simulator is built from. The test reads the files
// itself, not through a command, so that go test does not reuse an old result.
func copyRepository(t *testing.T, dir string) {
	t.Helper()
	for _, part := range []string{"internal", "cmd"} {
		if err := os.CopyFS(filepath.Join(dir, part), os.DirFS(filepath.Join("..", part))); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"go.mod", "go.sum"} {
		content, err := os.ReadFile(filepath.Join("..", name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// run returns the combined output of a command.
func run(t *testing.T, dir, name string, args ...string) (string, error) {
	t.Helper()
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func lastLines(s string, n int) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	return strings.Join(lines[max(0, len(lines)-n):], "\n")
}
