package interop

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Clean(filepath.Join(wd, ".."))
}

func jsHarnessDir(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Join(wd, "js")
}

func requireNodeAndHarness(t *testing.T) string {
	t.Helper()
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node binary not found in PATH; skipping official JS client interop test")
	}
	nm := filepath.Join(jsHarnessDir(t), "node_modules")
	if _, err := os.Stat(nm); err != nil {
		t.Skipf("JS dependencies not installed at %s (run 'npm --prefix interop/js install')", nm)
	}
	return nodeBin
}

func runNodeScript(t *testing.T, scriptPath string, args ...string) string {
	t.Helper()
	nodeBin := requireNodeAndHarness(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	cmdArgs := append([]string{scriptPath}, args...)
	cmd := exec.CommandContext(ctx, nodeBin, cmdArgs...)
	cmd.Dir = jsHarnessDir(t)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		t.Fatalf("node script %s failed: %v\n--- output ---\n%s", filepath.Base(scriptPath), err, out.String())
	}
	t.Logf("node script %s output:\n%s", filepath.Base(scriptPath), out.String())
	return out.String()
}

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func waitPortReady(t *testing.T, addr string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("server at %s did not become ready in time", addr)
}

func requireRedisClient(t *testing.T) redis.UniversalClient {
	t.Helper()
	if rawURL := os.Getenv("REDIS_URL"); rawURL != "" {
		opts, err := redis.ParseURL(rawURL)
		if err != nil {
			t.Fatalf("invalid REDIS_URL %q: %v", rawURL, err)
		}
		c := redis.NewClient(opts)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := c.Ping(ctx).Err(); err != nil {
			_ = c.Close()
			t.Fatalf("ping REDIS_URL failed: %v", err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}

	bin, err := exec.LookPath("redis-server")
	if err != nil {
		t.Skip("REDIS_URL not set and redis-server not found; skipping Redis cluster interop test")
	}

	port := freePort(t)
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	cmd := exec.Command(bin,
		"--port", fmt.Sprintf("%d", port),
		"--bind", "127.0.0.1",
		"--save", "",
		"--appendonly", "no",
		"--loglevel", "warning",
	)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start ephemeral redis-server: %v", err)
	}
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		}
	})
	waitPortReady(t, addr)

	c := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func runOfficialMochaSuite(t *testing.T, suiteDir string) {
	t.Helper()
	nodeBin := requireNodeAndHarness(t)
	harnessDir := jsHarnessDir(t)
	runner := filepath.Join(harnessDir, "run-official-suite.mjs")
	hookFile := filepath.Join(harnessDir, "resolve-from-harness.mjs")
	suiteFile := filepath.Join(suiteDir, "test-suite.js")

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, nodeBin,
		"--import", hookFile,
		runner,
		suiteFile,
	)
	cmd.Dir = harnessDir
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		t.Fatalf("official protocol suite %s FAILED: %v\n--- output ---\n%s", filepath.Base(suiteDir), err, out.String())
	}
	t.Logf("official protocol suite %s PASSED:\n%s", filepath.Base(suiteDir), out.String())
}

func mustListenPort3000(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:3000")
	if err != nil {
		t.Skipf("port 3000 unavailable (%v); skipping verbatim official protocol suite (hardcodes localhost:3000)", err)
	}
	return ln
}

func joinNonEmpty(ss []string) string {
	var out []string
	for _, s := range ss {
		if strings.TrimSpace(s) != "" {
			out = append(out, s)
		}
	}
	return strings.Join(out, ",")
}
