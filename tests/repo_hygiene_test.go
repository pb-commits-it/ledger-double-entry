package tests

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/pb-commits-it/ledger-double-entry/pkg/chaos"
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

func TestNoInternalReviewLabels(t *testing.T) {
	root := findRepoRoot(t)
	lawRe := regexp.MustCompile(`(?i)\bLaw\s+[0-9]+\b`)
	tagRe := regexp.MustCompile(`\b[BN][1-9]\b`)

	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		name := d.Name()
		if name == ".git" {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			if name == "vendor" {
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

func formatWithCommas(v int64) string {
	neg := v < 0
	if neg {
		v = -v
	}
	s := fmt.Sprintf("%d", v)
	n := len(s)
	if n <= 3 {
		if neg {
			return "-" + s
		}
		return s
	}
	var out strings.Builder
	if neg {
		out.WriteByte('-')
	}
	rem := n % 3
	if rem == 0 {
		rem = 3
	}
	out.WriteString(s[:rem])
	for i := rem; i < n; i += 3 {
		out.WriteByte(',')
		out.WriteString(s[i : i+3])
	}
	return out.String()
}

func loadBenchReport(t *testing.T, path string) chaos.Report {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var rep chaos.Report
	if err := json.Unmarshal(raw, &rep); err != nil {
		t.Fatalf("unmarshal %s: %v", path, err)
	}
	return rep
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

	sq := loadBenchReport(t, filepath.Join(root, "benchmarks", "sqlite-100k-sigkill.json"))
	pg := loadBenchReport(t, filepath.Join(root, "benchmarks", "postgres-100k-sigkill.json"))

	expectedTokens := []string{
		fmt.Sprintf("%s ops/s", formatWithCommas(sq.ThroughputOpsPerSec)),
		fmt.Sprintf("%s ops/s", formatWithCommas(pg.ThroughputOpsPerSec)),
		fmt.Sprintf("p50 %.1f ms / p95 %.1f ms", float64(sq.P50LatencyUs)/1000.0, float64(sq.P95LatencyUs)/1000.0),
		fmt.Sprintf("p50 %.1f ms / p95 %.1f ms", float64(pg.P50LatencyUs)/1000.0, float64(pg.P95LatencyUs)/1000.0),
		fmt.Sprintf("%s / %s", formatWithCommas(int64(sq.HeadSeq)), formatWithCommas(int64(pg.HeadSeq))),
		fmt.Sprintf("SQ TIP %s..%s", strings.ToUpper(sq.HeadHash[:10]), strings.ToUpper(sq.HeadHash[len(sq.HeadHash)-4:])),
		fmt.Sprintf("PG TIP %s..%s", strings.ToUpper(pg.HeadHash[:10]), strings.ToUpper(pg.HeadHash[len(pg.HeadHash)-4:])),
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
		text := string(raw)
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
		if strings.Contains(text, "<!--") {
			t.Errorf("%s must not contain XML comments; embed notices in <metadata>", rel)
		}
		if !strings.Contains(text, "<metadata>") || !strings.Contains(text, "SIL OPEN FONT LICENSE Version 1.1") {
			t.Errorf("%s must include SIL OFL 1.1 notice inside <metadata>", rel)
		}
		styleStart := strings.Index(text, "<style>")
		styleEnd := strings.Index(text, "</style>")
		if styleStart < 0 || styleEnd <= styleStart {
			t.Errorf("%s missing <style>...</style> block", rel)
		} else {
			stylePart := text[styleStart:styleEnd]
			if strings.Contains(stylePart, "IBM Plex Mono") {
				t.Errorf(`%s @font-face/CSS must not reference Reserved Font Name "IBM Plex Mono"`, rel)
			}
			if !strings.Contains(stylePart, `"LDE Mono"`) {
				t.Errorf(`%s @font-face/CSS must reference renamed subset "LDE Mono"`, rel)
			}
		}
		for _, u := range urlRe.FindAllString(text, -1) {
			if u != "http://www.w3.org/2000/svg" {
				t.Errorf("%s contains disallowed external URL %q", rel, u)
			}
		}
		for _, tok := range expectedTokens {
			if !strings.Contains(text, tok) {
				t.Errorf("%s missing benchmark parity token %q", rel, tok)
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
		"/v1/fx/convert",
		"/v1/batches",
		"/v1/scheduled",
		"/v1/scheduled/{id}/cancel",
	}
	for _, ep := range requiredEndpoints {
		if !strings.Contains(openapi, ep+":") {
			t.Errorf("api/openapi.yaml missing expected endpoint %q", ep)
		}
		if !strings.Contains(readme, ep) {
			t.Errorf("README.md must explicitly document Idempotency-Key endpoint %q", ep)
		}
	}
	for _, nonIdem := range []string{
		"POST /v1/accounts",
		"POST /v1/holds/sweep",
		"POST /v1/scheduled/materialize",
		"POST /v1/outbox/ack",
	} {
		if !strings.Contains(readme, nonIdem) {
			t.Errorf("README.md must document non-Idempotency-Key semantics for %q", nonIdem)
		}
	}
}

func TestRepoHygieneTreeAllowlist(t *testing.T) {
	if os.Getenv("LEDGER_STRICT_TREE_ALLOWLIST") != "1" {
		t.Skip("set LEDGER_STRICT_TREE_ALLOWLIST=1 to enforce strict top-level tree allowlist")
	}
	root := findRepoRoot(t)
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", root, err)
	}
	allowed := map[string]bool{
		".gitignore": true,
		"LICENSE":    true,
		"README.md":  true,
		"go.mod":     true,
		"go.sum":     true,
		"api":        true,
		"assets":     true,
		"benchmarks": true,
		"cmd":        true,
		"internal":   true,
		"pkg":        true,
		"scripts":    true,
		"tests":      true,
	}
	for _, entry := range entries {
		name := entry.Name()
		if name == ".git" {
			continue
		}
		if !allowed[name] {
			t.Errorf("unexpected top-level repository entry %q", name)
		}
	}
}
