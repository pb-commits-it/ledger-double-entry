package tests

import (
	"bytes"
	"encoding/xml"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func findRepoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("os.Getwd: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("could not locate go.mod above %s", dir)
		}
		dir = parent
	}
}

func TestNoGitHubActionsAndVerifyScriptPresent(t *testing.T) {
	root := findRepoRoot(t)

	if _, err := os.Stat(filepath.Join(root, ".github")); !os.IsNotExist(err) {
		t.Errorf("expected .github directory to be absent, stat err=%v", err)
	}

	verifyPath := filepath.Join(root, "scripts", "verify.sh")
	info, err := os.Stat(verifyPath)
	if err != nil {
		t.Errorf("expected scripts/verify.sh to exist: %v", err)
	} else {
		if !info.Mode().IsRegular() {
			t.Errorf("expected scripts/verify.sh to be a regular file")
		}
		if info.Mode()&0o111 == 0 {
			t.Errorf("expected scripts/verify.sh to be executable, mode=%v", info.Mode())
		}
	}

	readmeBytes, err := os.ReadFile(filepath.Join(root, "README.md"))
	if err != nil {
		t.Fatalf("read README.md: %v", err)
	}
	readme := string(readmeBytes)
	for _, banned := range []string{"GitHub Actions", "on every push"} {
		if strings.Contains(readme, banned) {
			t.Errorf("README.md must not contain stale CI reference %q", banned)
		}
	}
}

func TestNoInternalFactoryLabels(t *testing.T) {
	root := findRepoRoot(t)
	lawRe := regexp.MustCompile(`(?i)\bLaw\s+[0-9]+\b`)
	tagRe := regexp.MustCompile(`\b[BN][1-9]\b`)

	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			name := d.Name()
			if name == ".git" || name == "vendor" {
				return filepath.SkipDir
			}
			return nil
		}

		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		ext := strings.ToLower(filepath.Ext(path))
		switch ext {
		case ".go":
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, path, nil, parser.ParseComments)
			if err != nil {
				t.Errorf("parse %s: %v", rel, err)
				return nil
			}
			for _, cg := range file.Comments {
				for _, c := range cg.List {
					pos := fset.Position(c.Pos())
					if m := lawRe.FindString(c.Text); m != "" {
						t.Errorf("%s:%d: disallowed internal rule reference %q in comment", rel, pos.Line, m)
					}
					if m := tagRe.FindString(c.Text); m != "" {
						t.Errorf("%s:%d: disallowed internal review label %q in comment", rel, pos.Line, m)
					}
				}
			}
		case ".md", ".yaml", ".yml", ".sh", ".py":
			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			for idx, line := range strings.Split(string(raw), "\n") {
				if m := lawRe.FindString(line); m != "" {
					t.Errorf("%s:%d: disallowed internal rule reference %q", rel, idx+1, m)
				}
			}
		case ".svg":
			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			inStyle := false
			for idx, line := range strings.Split(string(raw), "\n") {
				if strings.Contains(line, "<style>") {
					inStyle = true
				}
				if !inStyle {
					if m := lawRe.FindString(line); m != "" {
						t.Errorf("%s:%d: disallowed internal rule reference %q", rel, idx+1, m)
					}
				}
				if strings.Contains(line, "</style>") {
					inStyle = false
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir: %v", err)
	}
}

func TestFontLicenseAndSVGHygiene(t *testing.T) {
	root := findRepoRoot(t)

	fontsBytes, err := os.ReadFile(filepath.Join(root, "assets", "FONTS.md"))
	if err != nil {
		t.Fatalf("read assets/FONTS.md: %v", err)
	}
	if !strings.Contains(string(fontsBytes), `Reserved Font Name "Plex"`) {
		t.Errorf(`assets/FONTS.md must include upstream SIL OFL notice with Reserved Font Name "Plex"`)
	}

	urlRe := regexp.MustCompile(`https?://[^\s"'<>)]+`)
	svgs := []string{
		filepath.Join("assets", "ledger-double-entry-plate.svg"),
		filepath.Join("assets", "ledger-double-entry-plate-dark.svg"),
	}
	for _, rel := range svgs {
		raw, err := os.ReadFile(filepath.Join(root, rel))
		if err != nil {
			t.Fatalf("read %s: %v", rel, err)
		}
		dec := xml.NewDecoder(bytes.NewReader(raw))
		for {
			_, err := dec.Token()
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Errorf("%s failed strict XML parse: %v", rel, err)
				break
			}
		}
		for _, u := range urlRe.FindAllString(string(raw), -1) {
			if u != "http://www.w3.org/2000/svg" {
				t.Errorf("%s contains disallowed external URL %q", rel, u)
			}
		}
	}
}

func TestIdempotencyKeyDocParity(t *testing.T) {
	root := findRepoRoot(t)

	readmeBytes, err := os.ReadFile(filepath.Join(root, "README.md"))
	if err != nil {
		t.Fatalf("read README.md: %v", err)
	}
	readme := string(readmeBytes)

	if strings.Contains(readme, "Every mutating operation requires the `Idempotency-Key`") {
		t.Errorf("README.md overstates Idempotency-Key requirement across all mutating operations")
	}

	openapiBytes, err := os.ReadFile(filepath.Join(root, "api", "openapi.yaml"))
	if err != nil {
		t.Fatalf("read api/openapi.yaml: %v", err)
	}
	openapi := string(openapiBytes)

	requiredEndpoints := []string{
		"/v1/transfers",
		"/v1/holds",
		"/v1/holds/{id}/capture",
		"/v1/holds/{id}/void",
	}
	for _, ep := range requiredEndpoints {
		if !strings.Contains(openapi, ep+":") {
			t.Errorf("api/openapi.yaml missing expected endpoint %q", ep)
		}
		if !strings.Contains(readme, ep) {
			t.Errorf("README.md must explicitly document Idempotency-Key endpoint %q", ep)
		}
	}
	for _, nonIdem := range []string{"POST /v1/accounts", "POST /v1/holds/sweep"} {
		if !strings.Contains(readme, nonIdem) {
			t.Errorf("README.md must document non-Idempotency-Key semantics for %q", nonIdem)
		}
	}
}
