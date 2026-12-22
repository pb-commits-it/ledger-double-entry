package chaos

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

func findModuleRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("could not locate go.mod above current directory")
		}
		dir = parent
	}
}

func buildLedgerdBinary(ctx context.Context, outDir string) (string, error) {
	modRoot, err := findModuleRoot()
	if err != nil {
		return "", err
	}
	binPath := filepath.Join(outDir, "ledgerd")
	if runtime.GOOS == "windows" {
		binPath += ".exe"
	}
	goBin := filepath.Join(runtime.GOROOT(), "bin", "go")
	cmd := exec.CommandContext(ctx, goBin, "build", "-o", binPath, "./cmd/ledgerd")
	cmd.Dir = modRoot
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("build ledgerd: %w: %s", err, string(out))
	}
	return binPath, nil
}

type daemonSupervisor struct {
	binPath   string
	driver    string
	dsn       string
	workDir   string
	readyFile string

	mu      sync.Mutex
	cmd     *exec.Cmd
	baseURL atomic.Value // string
	client  *http.Client
}

func newDaemonSupervisor(binPath, driver, dsn, workDir string) *daemonSupervisor {
	return &daemonSupervisor{
		binPath:   binPath,
		driver:    driver,
		dsn:       dsn,
		workDir:   workDir,
		readyFile: filepath.Join(workDir, "ledgerd.ready"),
		client:    &http.Client{Timeout: 2 * time.Second},
	}
}

func (d *daemonSupervisor) URL() string {
	v, _ := d.baseURL.Load().(string)
	return v
}

func (d *daemonSupervisor) Start(ctx context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.startLocked(ctx)
}

func (d *daemonSupervisor) startLocked(ctx context.Context) error {
	_ = os.Remove(d.readyFile)
	cmd := exec.Command(
		d.binPath,
		"--driver", d.driver,
		"--dsn", d.dsn,
		"--addr", "127.0.0.1:0",
		"--ready-file", d.readyFile,
	)
	cmd.Dir = d.workDir
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start ledgerd: %w", err)
	}
	d.cmd = cmd

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if err := ctx.Err(); err != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			return err
		}
		if raw, err := os.ReadFile(d.readyFile); err == nil {
			addr := strings.TrimSpace(string(raw))
			if addr != "" {
				url := "http://" + addr
				resp, hErr := d.client.Get(url + "/healthz")
				if hErr == nil {
					_ = resp.Body.Close()
					if resp.StatusCode == http.StatusOK {
						d.baseURL.Store(url)
						return nil
					}
				}
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	return fmt.Errorf("timed out waiting for ledgerd readiness")
}

// KillAndRestart sends SIGKILL (Process.Kill) to the active ledgerd daemon and immediately
// boots a fresh ledgerd subprocess on the same WAL/Postgres store, returning recovery duration.
func (d *daemonSupervisor) KillAndRestart(ctx context.Context) (time.Duration, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	t0 := time.Now()
	if d.cmd != nil && d.cmd.Process != nil {
		_ = d.cmd.Process.Kill()
		_ = d.cmd.Wait()
		d.cmd = nil
	}
	if err := d.startLocked(ctx); err != nil {
		return 0, err
	}
	return time.Since(t0), nil
}

func (d *daemonSupervisor) Stop() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.cmd != nil && d.cmd.Process != nil {
		_ = d.cmd.Process.Kill()
		_ = d.cmd.Wait()
		d.cmd = nil
	}
}
