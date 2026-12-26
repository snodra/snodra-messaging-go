package snodra

import (
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

const (
	readmeRepository = "https://github.com/snodra/snodra-messaging-go"
	readmeModule     = "github.com/snodra/snodra-messaging-go"
	readmeMascot     = "https://raw.githubusercontent.com/snodra/snodra-messaging-go/main/docs/assets/brand/svg/snodra-messaging.svg"
	readmeLicense    = "Apache-2.0"
	readmeCopyright  = "© 2026 Guilherme D'Amoreira."
	readmeContribute = "Branches off `main`, conventional commits, a pull request with a green workflow."
)

// readmeModules are the add-on modules under the root, each published with a README of its own
// (pkg.go.dev shows a module directory's README).
var readmeModules = []string{"observability", "kafka", "rabbitmq", "mongo", "sql"}

var readmeSections = []string{
	"What it is", "Install", "Add-ons", "A message type", "A handler", "An event",
	"Hub notices", "Documentation", "Contributing", "Releases", "License",
}

var moduleReadmeSections = []string{"What it is", "Install", "Usage", "Documentation", "Contributing", "Releases", "License"}

var readmeAllowedPrefixes = []string{
	"https://snodra.damoreira.com/",
	"https://github.com/snodra/",
	"https://raw.githubusercontent.com/snodra/",
	"https://img.shields.io/",
	"https://pkg.go.dev/",
}

// readmes are the repository README and every module README.
func readmes() []string {
	paths := []string{"README.md"}
	for _, m := range readmeModules {
		paths = append(paths, filepath.Join(m, "README.md"))
	}
	return paths
}

// goBlocks are the contents of the ```go fences of text, in order.
func goBlocks(text string) []string {
	var blocks []string
	for _, m := range regexp.MustCompile("(?s)```go\n(.*?)```").FindAllStringSubmatch(text, -1) {
		blocks = append(blocks, m[1])
	}
	return blocks
}

func readText(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func sections(text string) []string {
	var out []string
	for _, m := range regexp.MustCompile(`(?m)^## (.+)$`).FindAllStringSubmatch(text, -1) {
		out = append(out, m[1])
	}
	return out
}

// header checks that text opens with the shared header block and returns its badge lines.
func header(t *testing.T, path, text, mascot string, width int, title string) []string {
	t.Helper()
	pattern := `^<p align="center">\n` +
		`  <img alt="Snodra Messaging for Go mascot" src="` + regexp.QuoteMeta(mascot) + `" width="` + strconv.Itoa(width) + `">\n` +
		`</p>\n\n` +
		`<h1 align="center">` + regexp.QuoteMeta(title) + `</h1>\n\n` +
		`<p align="center">\n(?:  [^<\n].*\n){1,3}</p>\n\n` +
		`<p align="center">\n((?:  <.*\n)+)</p>\n\n` +
		`---\n\n## `
	m := regexp.MustCompile(pattern).FindStringSubmatch(text)
	if m == nil {
		t.Fatalf("%s does not open with the shared header block", path)
	}
	return strings.Split(strings.TrimSuffix(m[1], "\n"), "\n")
}

// section is the body of the ## section named name.
func section(text, name string) string {
	_, after, ok := strings.Cut(text, "\n## "+name+"\n\n")
	if !ok {
		return ""
	}
	body, _, _ := strings.Cut(after, "\n\n## ")
	return strings.TrimSpace(body)
}

func TestReadmeFollowsTheLibraryPattern(t *testing.T) {
	readme := readText(t, "README.md")
	badges := header(t, "README.md", readme, "docs/assets/brand/svg/snodra-messaging.svg", 160, "Snodra Messaging (Go)")
	expected := []string{
		readmeRepository + "/actions/workflows/ci.yml",
		"https://pkg.go.dev/badge/" + readmeModule + ".svg",
		"https://img.shields.io/github/v/release/snodra/snodra-messaging-go",
		"https://img.shields.io/badge/Go-",
		"https://snodra.damoreira.com/docs/messaging/go/",
		`href="LICENSE"`,
	}
	if len(badges) != len(expected) {
		t.Fatalf("the README has %d badges, want %d: %q", len(badges), len(expected), badges)
	}
	for i, needle := range expected {
		if !strings.Contains(badges[i], needle) {
			t.Errorf("badge %d is %q, want one with %q", i+1, badges[i], needle)
		}
	}
	if got := sections(readme); !reflect.DeepEqual(got, readmeSections) {
		t.Errorf("the README's sections are %q, want %q", got, readmeSections)
	}
	if !strings.Contains(readme, readmeContribute) {
		t.Error("the README lacks the Contributing sentence")
	}
	if want := "## License\n\n[" + readmeLicense + "](LICENSE) " + readmeCopyright; !strings.HasSuffix(strings.TrimSpace(readme), want) {
		t.Errorf("the README does not end with %q", want)
	}
	if !strings.Contains(readme, "https://snodra.damoreira.com/docs/messaging/go/testing/") {
		t.Error("the README does not link the testing page")
	}
}

func TestModuleReadmesFollowThePattern(t *testing.T) {
	for _, m := range readmeModules {
		t.Run(m, func(t *testing.T) {
			path := filepath.Join(m, "README.md")
			readme := readText(t, path)
			module := readmeModule + "/" + m
			badges := header(t, path, readme, readmeMascot, 120, module)
			if len(badges) != 3 {
				t.Fatalf("%s has %d badges, want 3: %q", path, len(badges), badges)
			}
			if !strings.Contains(badges[0], `href="https://pkg.go.dev/`+module+`"`) ||
				!strings.Contains(badges[0], `src="https://pkg.go.dev/badge/`+module+`.svg"`) {
				t.Errorf("%s: the first badge is not the module's Go reference: %s", path, badges[0])
			}
			if !strings.Contains(badges[1], "https://img.shields.io/badge/docs-snodra.damoreira.com") {
				t.Errorf("%s: the second badge is not the docs: %s", path, badges[1])
			}
			if !strings.Contains(badges[2], readmeRepository+"/blob/main/LICENSE") {
				t.Errorf("%s: the third badge is not the license: %s", path, badges[2])
			}
			if got := sections(readme); !reflect.DeepEqual(got, moduleReadmeSections) {
				t.Errorf("%s: the sections are %q, want %q", path, got, moduleReadmeSections)
			}
			if !strings.Contains(readme, readmeContribute) {
				t.Errorf("%s lacks the Contributing sentence", path)
			}
			releases := section(readme, "Releases")
			if strings.Contains(releases, "\n") || !strings.Contains(releases, "("+readmeRepository+"#releases)") {
				t.Errorf("%s: Releases is not one line linking %s#releases: %q", path, readmeRepository, releases)
			}
			want := "## License\n\n[" + readmeLicense + "](" + readmeRepository + "/blob/main/LICENSE) " + readmeCopyright
			if !strings.HasSuffix(strings.TrimSpace(readme), want) {
				t.Errorf("%s does not end with %q", path, want)
			}
		})
	}
}

func TestReadmeLinksArePublic(t *testing.T) {
	for _, path := range readmes() {
		// Links in the prose; the code blocks name example hosts.
		text := regexp.MustCompile("(?s)```.*?```").ReplaceAllString(readText(t, path), "")
		links := regexp.MustCompile(`https?://[^\s)>"'`+"`"+`]+`).FindAllString(text, -1)
		if len(links) == 0 {
			t.Errorf("%s has no links", path)
		}
		for _, l := range links {
			l = strings.TrimRight(l, ".,;")
			public := false
			for _, prefix := range readmeAllowedPrefixes {
				public = public || strings.HasPrefix(l, prefix)
			}
			if !public {
				t.Errorf("%s links to %s", path, l)
			}
		}
	}
	// pkg.go.dev shows a module README out of the repository: every link in it is absolute.
	for _, m := range readmeModules {
		path := filepath.Join(m, "README.md")
		text := readText(t, path)
		var relative []string
		for _, re := range []string{`\]\(([^)]*)\)`, `(?:src|href)="([^"]*)"`} {
			for _, target := range regexp.MustCompile(re).FindAllStringSubmatch(text, -1) {
				if !strings.HasPrefix(target[1], "https://") {
					relative = append(relative, target[1])
				}
			}
		}
		if len(relative) > 0 {
			t.Errorf("%s has relative links: %q", path, relative)
		}
	}
}

// Every `go get` line of every README asks for the release this tree is: @v + Version, which
// scripts/bump-version.sh writes into the READMEs in the release commit. Each module README
// installs its own module, and the repository README all six.
func TestReadmeInstallLinesNameTheVersion(t *testing.T) {
	modules := map[string]bool{readmeModule: true}
	for _, m := range readmeModules {
		modules[readmeModule+"/"+m] = true
	}
	for _, path := range readmes() {
		installed := map[string]bool{}
		for _, line := range strings.Split(readText(t, path), "\n") {
			if !strings.HasPrefix(strings.TrimSpace(line), "go get ") {
				continue
			}
			f := strings.Fields(line)
			if len(f) < 3 {
				t.Errorf("%s: a go get line names no module: %q", path, line)
				continue
			}
			module, version, ok := strings.Cut(f[2], "@")
			if !ok || version != "v"+Version {
				t.Errorf("%s: an install line does not ask for @v%s: %s", path, Version, line)
			}
			if !modules[module] {
				t.Errorf("%s: an install line names %s, which this repository does not publish", path, module)
			}
			installed[module] = true
		}
		want := []string{readmeModule}
		if path != "README.md" {
			want = []string{readmeModule + "/" + filepath.Dir(path)}
		} else {
			for _, m := range readmeModules {
				want = append(want, readmeModule+"/"+m)
			}
		}
		for _, m := range want {
			if !installed[m] {
				t.Errorf("%s has no install line for %s", path, m)
			}
		}
	}
}

// snippets are the regions between "// snippet:begin <name>" and "// snippet:end" of the
// example files, the indentation of their begin marker removed.
func snippets(t *testing.T, path string) []string {
	t.Helper()
	var out []string
	var cur []string
	in, indent := false, ""
	for _, line := range strings.Split(readText(t, path), "\n") {
		switch trimmed := strings.TrimSpace(line); {
		case strings.HasPrefix(trimmed, "// snippet:begin"):
			in, cur = true, nil
			indent = line[:len(line)-len(strings.TrimLeft(line, " \t"))]
		case trimmed == "// snippet:end":
			if in {
				out = append(out, strings.Join(cur, "\n"))
			}
			in = false
		case in:
			cur = append(cur, strings.TrimPrefix(line, indent))
		}
	}
	return out
}

// Every Go block of a README is a region of an example file the compiler checks: the repository
// README's come from example_test.go (or observability/example_test.go), a module README's from
// that module's own example_test.go, since each module builds on its own. The other regions are
// the site's Go pages' snippets.
func TestEveryReadmeSnippetIsCompiled(t *testing.T) {
	sources := map[string][]string{"README.md": {"example_test.go", filepath.Join("observability", "example_test.go")}}
	for _, m := range readmeModules {
		sources[filepath.Join(m, "README.md")] = []string{filepath.Join(m, "example_test.go")}
	}
	for _, path := range readmes() {
		known := map[string]bool{}
		for _, source := range sources[path] {
			for _, c := range snippets(t, source) {
				known[strings.TrimSpace(c)] = true
			}
		}
		blocks := goBlocks(readText(t, path))
		if len(blocks) == 0 {
			t.Errorf("%s has no Go block", path)
		}
		for _, b := range blocks {
			if !known[strings.TrimSpace(b)] {
				t.Errorf("a Go block of %s is not compiled by %v:\n%s", path, sources[path], b)
			}
		}
	}
}
