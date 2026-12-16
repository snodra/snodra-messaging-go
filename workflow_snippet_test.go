package snodra

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The release workflow builds a consumer module from a Go program in release.yml; that program
// is built here against this checkout, so an API rename cannot leave it behind.
func TestTheReleaseWorkflowsConsumerCompiles(t *testing.T) {
	if testing.Short() {
		t.Skip("builds a module")
	}
	yml, err := os.ReadFile(filepath.Join(".github", "workflows", "release.yml"))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?s)cat > main\.go <<'EOF'\n(.*?)\n\s*EOF\n`).FindSubmatch(yml)
	if m == nil {
		t.Fatal("release.yml has no consumer program")
	}
	var lines []string
	for _, line := range strings.Split(string(m[1]), "\n") {
		lines = append(lines, strings.TrimPrefix(line, "          "))
	}
	root, err := filepath.Abs(".")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	write := func(name, content string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("main.go", strings.Join(lines, "\n")+"\n")
	write("go.mod", "module example.com/consumer\n\ngo 1.26.0\n\n"+
		"require (\n\tgithub.com/snodra/snodra-messaging-go v0.0.0\n\tgithub.com/snodra/snodra-messaging-go/observability v0.0.0\n)\n\n"+
		"replace github.com/snodra/snodra-messaging-go => "+root+"\n"+
		"replace github.com/snodra/snodra-messaging-go/observability => "+filepath.Join(root, "observability")+"\n")
	// observability's go.sum covers every module the program needs; the go command fetches what
	// the module cache lacks, as the core's own tests do.
	sums, err := os.ReadFile(filepath.Join(root, "observability", "go.sum"))
	if err != nil {
		t.Fatal(err)
	}
	write("go.sum", string(sums))
	cmd := exec.Command("go", "vet", ".")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=-mod=mod")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("the release workflow's consumer does not compile:\n%s", out)
	}
}
