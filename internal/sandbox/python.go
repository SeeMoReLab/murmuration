// Package sandbox runs untrusted, model-generated code under resource limits:
// it writes the candidate to a tmp file, prepends a resource.setrlimit
// preamble, and execs python3 with a wall-clock timeout.
//
// This is "soft" isolation — no namespaces, no chroot — which suits a research
// harness on a trusted machine, not production traffic. The trust boundary here
// is the LLM output, not other tenants.
//
// Reproducibility, which validator.Rank depends on: PYTHONHASHSEED=0 fixes
// hash() ordering, `python3 -I -B` ignores user site-packages and skips .pyc
// writes, and a PATH-only env keeps outcomes stable across nodes.
//
// Wall-clock time and memory are NOT reproducible across nodes. Result.Passed
// folds a timeout into "failed", so a candidate finishing near the limit is
// ranked differently on a loaded node — see the warning on validator.Code.
package sandbox

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

// Result is what the runner reports back to the caller. Passed is true iff the
// subprocess exited 0 within the wall-clock budget.
type Result struct {
	Passed   bool
	Stdout   string
	Stderr   string
	Duration time.Duration
	TimedOut bool
	ExitCode int
}

// Config controls one Python execution.
type Config struct {
	// Code is the Python program to run.
	Code string
	// Timeout is the wall-clock cap. Required (>0).
	Timeout time.Duration
	// CPUSeconds caps RLIMIT_CPU. 0 means no extra CPU limit beyond Timeout.
	CPUSeconds int
	// MemoryMB caps RLIMIT_AS (on linux; best-effort on macOS).
	MemoryMB int
	// Python is the interpreter to invoke. Defaults to "python3".
	Python string
}

// RunPython executes cfg.Code under the configured limits. It never panics on
// bad code: subprocess failures map to Result.{ExitCode, Stderr, TimedOut}.
func RunPython(ctx context.Context, cfg Config) Result {
	if cfg.Timeout <= 0 {
		return Result{Stderr: "sandbox: Timeout must be > 0"}
	}
	python := cfg.Python
	if python == "" {
		python = "python3"
	}

	tmpDir, err := os.MkdirTemp("", "bft-sandbox-*")
	if err != nil {
		return Result{Stderr: fmt.Sprintf("sandbox: mkdir tmp: %v", err)}
	}
	defer os.RemoveAll(tmpDir)

	scriptPath := filepath.Join(tmpDir, "candidate.py")
	full := preamble(cfg) + "\n" + cfg.Code + "\n"
	if err := os.WriteFile(scriptPath, []byte(full), 0o600); err != nil {
		return Result{Stderr: fmt.Sprintf("sandbox: write script: %v", err)}
	}

	runCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()

	cmd := exec.CommandContext(runCtx, python, "-I", "-B", scriptPath)
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"PYTHONHASHSEED=0",
		"PYTHONDONTWRITEBYTECODE=1",
		"LC_ALL=C",
	}
	cmd.Dir = tmpDir

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	start := time.Now()
	err = cmd.Run()
	duration := time.Since(start)

	res := Result{
		Stdout:   stdout.String(),
		Stderr:   stderr.String(),
		Duration: duration,
	}
	switch {
	case runCtx.Err() == context.DeadlineExceeded:
		res.TimedOut = true
		res.Stderr = strings.TrimSpace(res.Stderr + "\nsandbox: wall-clock timeout")
	case err == nil:
		res.Passed = true
	default:
		if ee, ok := err.(*exec.ExitError); ok {
			res.ExitCode = ee.ExitCode()
		} else {
			res.Stderr = strings.TrimSpace(res.Stderr + "\nsandbox: exec error: " + err.Error())
		}
	}
	return res
}

// preamble applies the configured rlimits before any user code runs. RLIMIT_AS
// is wrapped in try/except because macOS often rejects it, and a failure to set
// a limit must not crash the candidate.
func preamble(cfg Config) string {
	var b strings.Builder
	b.WriteString("import sys, resource\n")
	if cfg.CPUSeconds > 0 {
		fmt.Fprintf(&b, "resource.setrlimit(resource.RLIMIT_CPU, (%d, %d))\n",
			cfg.CPUSeconds, cfg.CPUSeconds)
	}
	if cfg.MemoryMB > 0 && runtime.GOOS != "darwin" {
		// macOS routinely ignores RLIMIT_AS; we skip it there to avoid
		// surprising EINVAL inside candidate code.
		mem := int64(cfg.MemoryMB) * 1024 * 1024
		fmt.Fprintf(&b, "try:\n    resource.setrlimit(resource.RLIMIT_AS, (%d, %d))\nexcept (ValueError, OSError):\n    pass\n",
			mem, mem)
	}
	return b.String()
}
